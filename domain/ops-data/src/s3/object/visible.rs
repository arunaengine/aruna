//! Lists only what a caller may see: a common prefix shows once an entry below it does, and a
//! cursor names only shown entries, or is sealed when a page stops among hidden ones.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::effects::{Effect, NetEffect};
use aruna_core::events::{Event, NetEvent};
use std::collections::VecDeque;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::cursor;
use aruna_core::keyspaces::{BLOB_HEAD_KEYSPACE, VFS_WATCH_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{BlobHeadKey, CurrentVersionPointer};
use aruna_core::structs::storage::link::LinkTarget;
use aruna_core::structs::storage::vfs::{VfsWatchKey, decode_token};
use aruna_core::types::{Key, Value};
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::s3::object::link::{LinkCaller, LinkError, LinkNode, TargetVisibleOperation};
use crate::s3::object::list::{
    ListBucketError, ListBucketInput, ListBucketOperation, ListBucketResult, ListContinuationToken,
    ListedObject,
};

/// Hidden entries one listing request examines at most. A page that reaches it ends early and
/// its sealed cursor resumes there, so it bounds the work of one request, never its results.
pub const SCAN_BUDGET: usize = 1_000;

/// The bytes a sealed position adds to its plain one: its tag, nonce and authentication tag.
const SEALED_OVERHEAD: usize = 1 + 24 + 16;

/// Whether `text` has the shape of a sealed cursor: the mark, then base64 of a sealed position.
/// One that does not open, as after a restart of the node, is refused, never read as a key.
pub fn is_sealed(text: &str) -> bool {
    cursor::position_bytes(text).is_some_and(|sealed| sealed.len() > SEALED_OVERHEAD)
}

/// Where a listing stands among hidden entries: after the last examined entry, and inside a
/// common prefix whose shown entry is still sought, with that search's own position.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct HiddenCursor {
    pub position: Option<ListContinuationToken>,
    pub pending: Option<(String, Option<Vec<u8>>)>,
}

/// Where the next page of a listing starts.
#[derive(Clone, Debug, PartialEq)]
pub enum NextPage {
    /// After the last shown entry, a position the caller already saw.
    After(ListContinuationToken),
    /// Among hidden entries, sealed.
    Sealed(String),
}

/// One page of shown entries.
#[derive(Debug, PartialEq)]
pub struct VisiblePage<O = ListedObject> {
    pub objects: Vec<O>,
    pub prefixes: Vec<String>,
    pub next: Option<NextPage>,
    /// The snapshot witness changed around a listing read: the page is empty and the caller
    /// discards the slice, then retries from its current binding.
    pub stale: bool,
}

impl<O> Default for VisiblePage<O> {
    fn default() -> Self {
        Self {
            objects: Vec::new(),
            prefixes: Vec::new(),
            next: None,
            stale: false,
        }
    }
}

/// What must still hold around every listing read, so a file server slice of a directory
/// whose proof changed is discarded instead of shown.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SnapshotWitness {
    /// The head of `key` holds the live object `life_id`.
    Head { key: String, life_id: Ulid },
    /// The head of `key` is still the absent or marker predecessor an unpublished name was
    /// created over, and its watch key still holds `watch_token` when one is given.
    StagedPredecessor {
        key: String,
        expected_predecessor: Option<Ulid>,
        watch_token: Option<Ulid>,
    },
}

impl SnapshotWitness {
    /// The head row, then the watch key when a token is checked.
    fn reads(&self, bucket: &str) -> Option<Vec<(String, Key)>> {
        let (key, token) = match self {
            Self::Head { key, .. } => (key, None),
            Self::StagedPredecessor {
                key, watch_token, ..
            } => (key, *watch_token),
        };
        let head = BlobHeadKey::new(bucket, key.as_str()).to_bytes().ok()?;
        let mut reads = vec![(BLOB_HEAD_KEYSPACE.to_string(), Key::from(head))];
        if token.is_some() {
            let watch = VfsWatchKey::new(bucket, key.as_str()).to_bytes().ok()?;
            reads.push((VFS_WATCH_KEYSPACE.to_string(), Key::from(watch)));
        }
        Some(reads)
    }

    /// Whether the rows `reads` asked for still prove the witness; an unreadable row does not.
    fn holds(&self, values: &[Option<Value>]) -> bool {
        let head = values.first().and_then(Option::as_ref);
        let head = head.map(|value| CurrentVersionPointer::from_bytes(value.as_ref()));
        let Some(head) = head.transpose().ok() else {
            return false;
        };
        match self {
            Self::Head { life_id, .. } => head.and_then(|head| head.life_id) == Some(*life_id),
            Self::StagedPredecessor {
                expected_predecessor,
                watch_token,
                ..
            } => {
                let token = values.get(1).and_then(Option::as_ref);
                let token = token.and_then(|value| decode_token(value.as_ref()).ok());
                head.as_ref().map(|head| head.version_id) == *expected_predecessor
                    && head.is_none_or(|head| head.life_id.is_none())
                    && watch_token.is_none_or(|watch| token == Some(watch))
            }
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum VisibleError<E, L = ListBucketError> {
    List(L),
    Shows(E),
    Cursor,
    /// The sealed cursor the page resumes at does not open, as one of another process.
    Unopened,
    Io(IoError),
}

impl<E, L> From<IoError> for VisibleError<E, L> {
    fn from(error: IoError) -> Self {
        Self::Io(error)
    }
}

/// One page a source answered at a position, in its own key order.
#[derive(Debug, PartialEq)]
pub struct Listed<O> {
    pub objects: Vec<O>,
    pub prefixes: Vec<String>,
    pub next: Option<ListContinuationToken>,
}

/// Where a visible listing reads its pages: this node's records, or another member's.
pub trait ListSource: Send + std::fmt::Debug + PartialEq {
    type Object: Send + std::fmt::Debug + PartialEq + 'static;
    type Error: Send + std::fmt::Debug + PartialEq + 'static;
    fn call(&self, input: &ListBucketInput) -> IoCall;
    fn take(&self, result: IoResult) -> Result<Listed<Self::Object>, ListFailure<Self::Error>>;
    fn key(object: &Self::Object) -> &str;
}

/// Why a source gave no page.
#[derive(Debug, PartialEq)]
pub enum ListFailure<E> {
    Source(E),
    Io(IoError),
}

impl<E> From<IoError> for ListFailure<E> {
    fn from(error: IoError) -> Self {
        Self::Io(error)
    }
}

impl<S, L> From<ListFailure<L>> for VisibleError<S, L> {
    fn from(failure: ListFailure<L>) -> Self {
        match failure {
            ListFailure::Source(error) => Self::List(error),
            ListFailure::Io(error) => Self::Io(error),
        }
    }
}

/// Whether an entry shows: known at once, or after one call.
pub enum Shown {
    Decided(bool),
    Ask(IoCall),
}

/// Which entries of a listing a caller sees.
pub trait ShowRule: Send + std::fmt::Debug + PartialEq {
    type Object;
    type Error: Send + std::fmt::Debug + PartialEq + 'static;
    fn shows(&self, object: &Self::Object) -> Shown;
    /// The answer to the call of [`Shown::Ask`].
    fn answered(&self, result: IoResult) -> Result<Result<bool, Self::Error>, IoError>;
    /// Whether a common prefix may show at all.
    fn groups(&self, prefix: &str) -> bool;
}

/// This node's records of a bucket, inside `bounds` when given.
#[derive(Debug, PartialEq)]
pub struct RecordSource {
    pub bounds: Option<(String, Option<String>)>,
}

impl ListSource for RecordSource {
    type Object = ListedObject;
    type Error = ListBucketError;

    fn call(&self, input: &ListBucketInput) -> IoCall {
        let list = ListBucketOperation::new(input.clone());
        IoCall::child(match self.bounds.clone() {
            Some((lower, upper)) => list.with_bounds(lower, upper),
            None => list,
        })
    }

    fn take(&self, result: IoResult) -> Result<Listed<ListedObject>, ListFailure<ListBucketError>> {
        let listed = result.child::<ListBucketResult, ListBucketError>()?;
        let listed = listed.map_err(ListFailure::Source)?;
        Ok(Listed {
            objects: listed.objects,
            prefixes: listed.common_prefixes,
            next: listed.continuation_token,
        })
    }

    fn key(object: &ListedObject) -> &str {
        &object.head.key
    }
}

/// The keys and common prefixes a caller may see.
pub trait ListingKeys: Send + std::fmt::Debug + PartialEq {
    fn allows(&self, key: &str) -> bool;
    fn groups(&self, prefix: &str) -> bool;
}

/// Shows the allowed keys of a local listing, a link only when its caller may read the target.
#[derive(Debug, PartialEq)]
pub struct LinkShows<K> {
    pub keys: K,
    pub caller: LinkCaller,
    pub realm_id: RealmId,
    pub node: LinkNode,
}

impl<K: ListingKeys> ShowRule for LinkShows<K> {
    type Object = ListedObject;
    type Error = LinkError;

    fn shows(&self, object: &ListedObject) -> Shown {
        if !self.keys.allows(&object.head.key) {
            return Shown::Decided(false);
        }
        let Some(link) = object.link.as_ref() else {
            return Shown::Decided(true);
        };
        match LinkTarget::of(link, self.realm_id) {
            Some(target) => {
                let visible = TargetVisibleOperation::new(&self.caller, &target, self.node);
                Shown::Ask(IoCall::child(visible))
            }
            None => Shown::Decided(false),
        }
    }

    fn answered(&self, result: IoResult) -> Result<Result<bool, LinkError>, IoError> {
        result.child::<bool, LinkError>()
    }

    fn groups(&self, prefix: &str) -> bool {
        self.keys.groups(prefix)
    }
}

/// The token that resumes after `entry`, past its whole group when it is a common prefix.
pub fn after_entry(bucket: &str, entry: &str, group: bool) -> ListContinuationToken {
    ListContinuationToken {
        last_key: format!("{bucket}/{entry}").into_bytes(),
        last_common_prefix: group.then(|| entry.to_string()),
    }
}

#[derive(Debug, PartialEq)]
enum Entry<O> {
    Object(O),
    Group(String),
}

/// An entry being decided: its name, whether it is a group, and the position after it.
#[derive(Debug, PartialEq)]
struct EntryPlace {
    name: String,
    group: bool,
    position: ListContinuationToken,
}

/// What a finished search below a common prefix is for.
#[derive(Debug, PartialEq)]
enum ProbeFor {
    Hidden(HiddenCursor),
    Entry(EntryPlace),
}

/// The search for one shown entry below a common prefix.
#[derive(Debug, PartialEq)]
struct Probe<O> {
    group: String,
    input: ListBucketInput,
    objects: VecDeque<O>,
    next: Option<ListContinuationToken>,
    current: Option<O>,
    purpose: ProbeFor,
}

enum ProbeEnd {
    Shown,
    Empty,
    Stopped(Vec<u8>),
}

#[derive(Debug, PartialEq)]
enum VisibleStep<O> {
    /// The sealed cursor the page resumes at is opened.
    Opened,
    /// The cursor the page ends at is sealed.
    Sealed,
    Page,
    Object(O, EntryPlace),
    ProbePage,
    ProbeObject,
    /// The witness read before the first listing, or after a page it holds until then.
    Witness(Option<(Listed<O>, bool)>),
}

/// One page of the entries a rule admits, from the input's position or a hidden one. A common
/// prefix shows once an entry below it does. A page that met hidden entries ends after its last
/// shown one, or sealed when it showed none.
#[derive(Debug, PartialEq)]
pub struct VisiblePageOperation<S: ListSource, R> {
    source: S,
    rule: R,
    input: ListBucketInput,
    hidden: Option<HiddenCursor>,
    /// A sealed cursor the page resumes at, opened before the first listing.
    opening: Option<Vec<u8>>,
    bucket: String,
    max: usize,
    budget: usize,
    page: VisiblePage<S::Object>,
    last: Option<(String, bool)>,
    entries: VecDeque<Entry<S::Object>>,
    more: Option<ListContinuationToken>,
    probe: Option<Probe<S::Object>>,
    step: VisibleStep<S::Object>,
    /// The caller's deadline in Unix milliseconds, compared with the runner's stamped time.
    deadline_ms: Option<u64>,
    now_ms: u64,
    witness: Option<SnapshotWitness>,
}

type VisibleTurn<S, R> = Result<
    Next<VisiblePage<<S as ListSource>::Object>>,
    VisibleError<<R as ShowRule>::Error, <S as ListSource>::Error>,
>;

/// How the page ends after an entry, `None` while it goes on.
type VisibleStop<S, R> = Result<
    Option<Next<VisiblePage<<S as ListSource>::Object>>>,
    VisibleError<<R as ShowRule>::Error, <S as ListSource>::Error>,
>;

impl<S, R> VisiblePageOperation<S, R>
where
    S: ListSource,
    R: ShowRule<Object = S::Object>,
{
    pub fn new(source: S, rule: R, input: ListBucketInput, hidden: Option<HiddenCursor>) -> Self {
        Self {
            source,
            rule,
            max: (input.max_keys).unwrap_or(ListBucketOperation::DEFAULT_MAX_KEYS),
            bucket: input.bucket.clone(),
            input,
            hidden,
            opening: None,
            budget: SCAN_BUDGET,
            page: VisiblePage::default(),
            last: None,
            entries: VecDeque::new(),
            more: None,
            probe: None,
            step: VisibleStep::Page,
            deadline_ms: None,
            now_ms: 0,
            witness: None,
        }
    }

    /// Ends the page at a resumable cursor once the runner's time reaches `deadline_ms`.
    pub fn with_deadline(mut self, deadline_ms: Option<u64>) -> Self {
        self.deadline_ms = deadline_ms;
        self
    }

    /// Checks `witness` before the first listing read and after each one.
    pub fn with_witness(mut self, witness: SnapshotWitness) -> Self {
        self.witness = Some(witness);
        self
    }

    /// The scan budget is spent or the deadline passed, so the page ends at a cursor.
    fn exhausted(&self) -> bool {
        let late = (self.deadline_ms).is_some_and(|deadline| self.now_ms >= deadline);
        self.budget == 0 || late
    }

    /// Reads the witness and holds `listed` until it answers; `None` without a witness.
    fn check_witness(&mut self, listed: Option<(Listed<S::Object>, bool)>) -> VisibleTurn<S, R> {
        let reads = self
            .witness
            .as_ref()
            .map(|witness| witness.reads(&self.bucket));
        match (reads, listed) {
            (None, None) => self.begin(),
            (None, Some((list, false))) => self.page_read(list),
            (None, Some((list, true))) => self.probe_listed(list),
            (Some(None), _) => self.stale(),
            (Some(Some(reads)), listed) => {
                self.step = VisibleStep::Witness(listed);
                Ok(Next::Call(IoCall::Read(reads)))
            }
        }
    }

    fn witness_read(
        &mut self,
        values: Vec<Option<Value>>,
        listed: Option<(Listed<S::Object>, bool)>,
    ) -> VisibleTurn<S, R> {
        let holds = (self.witness.as_ref()).is_some_and(|witness| witness.holds(&values));
        match (holds, listed) {
            (false, _) => self.stale(),
            (true, None) => self.begin(),
            (true, Some((list, false))) => self.page_read(list),
            (true, Some((list, true))) => self.probe_listed(list),
        }
    }

    /// Discards everything found so far: the slice is reported stale.
    fn stale(&mut self) -> VisibleTurn<S, R> {
        self.page = VisiblePage {
            stale: true,
            ..VisiblePage::default()
        };
        self.done()
    }

    fn done(&mut self) -> VisibleTurn<S, R> {
        Ok(Next::Done(std::mem::take(&mut self.page)))
    }

    fn end_at(&mut self, next: NextPage) -> VisibleTurn<S, R> {
        self.page.next = Some(next);
        self.done()
    }

    /// Resumes at the hidden position a sealed cursor holds once it is opened.
    pub fn opening(mut self, sealed: Vec<u8>) -> Self {
        self.opening = Some(sealed);
        self
    }

    /// Ends the page at `hidden`, once this process sealed it.
    fn seal_end(&mut self, hidden: &HiddenCursor) -> VisibleTurn<S, R> {
        let position = postcard::to_allocvec(hidden).map_err(|_| VisibleError::Cursor)?;
        self.step = VisibleStep::Sealed;
        Ok(Next::Call(
            Effect::Net(NetEffect::SealPosition(position)).into(),
        ))
    }

    fn start(&mut self) -> VisibleTurn<S, R> {
        self.check_witness(None)
    }

    fn begin(&mut self) -> VisibleTurn<S, R> {
        let Some(hidden) = self.hidden.take() else {
            return self.list_page();
        };
        self.input.continuation_token = hidden.position.clone();
        self.input.start_after = None;
        match hidden.pending.clone() {
            Some((group, at)) => self.start_probe(group, at, ProbeFor::Hidden(hidden)),
            None => self.list_page(),
        }
    }

    fn after_last(&self) -> Option<NextPage> {
        let (key, group) = self.last.as_ref()?;
        Some(NextPage::After(after_entry(&self.bucket, key, *group)))
    }

    fn list_page(&mut self) -> VisibleTurn<S, R> {
        self.step = VisibleStep::Page;
        Ok(Next::Call(self.source.call(&self.input)))
    }

    fn page_read(&mut self, list: Listed<S::Object>) -> VisibleTurn<S, R> {
        // A page of only tombstones costs one, so a long run of them still ends the request.
        if list.objects.is_empty() && list.prefixes.is_empty() {
            self.budget = self.budget.saturating_sub(1);
        }
        self.more = list.next;
        let mut entries: Vec<_> = (list.objects.into_iter().map(Entry::Object))
            .chain(list.prefixes.into_iter().map(Entry::Group))
            .collect();
        entries.sort_by(|left, right| Self::name(left).cmp(Self::name(right)));
        self.entries = entries.into();
        self.next_entry()
    }

    fn name(entry: &Entry<S::Object>) -> &str {
        match entry {
            Entry::Object(object) => S::key(object),
            Entry::Group(group) => group,
        }
    }

    /// Takes entries in a loop, as one page may hold a long run decided without any call.
    fn next_entry(&mut self) -> VisibleTurn<S, R> {
        loop {
            let Some(entry) = self.entries.pop_front() else {
                return match (self.more.take(), self.after_last()) {
                    (None, _) => self.done(),
                    (Some(_), Some(next)) => self.end_at(next),
                    (Some(token), None) if self.exhausted() => {
                        let position = Some(token);
                        self.seal_end(&HiddenCursor {
                            position,
                            pending: None,
                        })
                    }
                    (Some(token), None) => {
                        self.input.continuation_token = Some(token);
                        self.input.start_after = None;
                        self.list_page()
                    }
                };
            };
            let name = Self::name(&entry).to_string();
            let group = matches!(entry, Entry::Group(_));
            let position = after_entry(&self.bucket, &name, group);
            let place = EntryPlace {
                name,
                group,
                position,
            };
            let (shown, cost) = match entry {
                Entry::Object(object) => match self.rule.shows(&object) {
                    Shown::Decided(shown) => (shown, self.keep_object(object, shown)),
                    Shown::Ask(call) => {
                        self.step = VisibleStep::Object(object, place);
                        return Ok(Next::Call(call));
                    }
                },
                Entry::Group(prefix) if self.rule.groups(&prefix) => {
                    return self.start_probe(prefix, None, ProbeFor::Entry(place));
                }
                Entry::Group(_) => (false, 1),
            };
            if let Some(end) = self.settle_entry(place, shown, cost)? {
                return Ok(end);
            }
        }
    }

    /// Puts a shown object on the page and answers what the entry costs.
    fn keep_object(&mut self, object: S::Object, shown: bool) -> usize {
        if !shown {
            return 1;
        }
        self.page.objects.push(object);
        0
    }

    fn object_decided(
        &mut self,
        object: S::Object,
        place: EntryPlace,
        shown: bool,
    ) -> VisibleTurn<S, R> {
        let cost = self.keep_object(object, shown);
        self.entry_done(place, shown, cost)
    }

    fn entry_done(&mut self, place: EntryPlace, shown: bool, cost: usize) -> VisibleTurn<S, R> {
        match self.settle_entry(place, shown, cost)? {
            Some(end) => Ok(end),
            None => self.next_entry(),
        }
    }

    /// A hidden entry costs one; a prefix pays for the hidden entries its probe met.
    fn settle_entry(&mut self, place: EntryPlace, shown: bool, cost: usize) -> VisibleStop<S, R> {
        let EntryPlace {
            name,
            group,
            position,
        } = place;
        self.budget = self.budget.saturating_sub(cost);
        if shown {
            self.last = Some((name, group));
        }
        let rest = !self.entries.is_empty() || self.more.is_some();
        let full = self.page.objects.len() + self.page.prefixes.len() >= self.max;
        if (full || self.exhausted()) && rest {
            let Some(next) = self.after_last() else {
                let hidden = HiddenCursor {
                    position: Some(position),
                    pending: None,
                };
                return self.seal_end(&hidden).map(Some);
            };
            return self.end_at(next).map(Some);
        }
        if !shown {
            self.input.continuation_token = Some(position);
        }
        Ok(None)
    }

    /// Seeks one shown entry below `group`; the first page holds one entry, as the first entry
    /// of a prefix usually shows.
    fn start_probe(
        &mut self,
        group: String,
        at: Option<Vec<u8>>,
        purpose: ProbeFor,
    ) -> VisibleTurn<S, R> {
        let input = ListBucketInput {
            prefix: Some(group.clone()),
            delimiter: None,
            continuation_token: at.map(|last_key| ListContinuationToken {
                last_key,
                last_common_prefix: None,
            }),
            start_after: None,
            max_keys: Some(1),
            ..self.input.clone()
        };
        let call = self.source.call(&input);
        self.probe = Some(Probe {
            group,
            input,
            objects: VecDeque::new(),
            next: None,
            current: None,
            purpose,
        });
        self.step = VisibleStep::ProbePage;
        Ok(Next::Call(call))
    }

    fn probe_next(&mut self) -> VisibleTurn<S, R> {
        loop {
            let probe = self.probe.as_mut().ok_or(IoError::Unfinished)?;
            let Some(object) = probe.objects.pop_front() else {
                let Some(token) = probe.next.take() else {
                    return self.probe_end(ProbeEnd::Empty);
                };
                if self.exhausted() {
                    return self.probe_end(ProbeEnd::Stopped(token.last_key));
                }
                let probe = self.probe.as_mut().ok_or(IoError::Unfinished)?;
                probe.input.continuation_token = Some(token);
                probe.input.max_keys = None;
                let call = self.source.call(&probe.input);
                self.step = VisibleStep::ProbePage;
                return Ok(Next::Call(call));
            };
            match self.rule.shows(&object) {
                Shown::Decided(shown) => {
                    if let Some(end) = self.probe_stop(&object, shown) {
                        return self.probe_end(end);
                    }
                }
                Shown::Ask(call) => {
                    probe.current = Some(object);
                    self.step = VisibleStep::ProbeObject;
                    return Ok(Next::Call(call));
                }
            }
        }
    }

    /// How a decided object ends the probe, `None` while it goes on.
    fn probe_stop(&mut self, object: &S::Object, shown: bool) -> Option<ProbeEnd> {
        if shown {
            return Some(ProbeEnd::Shown);
        }
        self.budget = self.budget.saturating_sub(1);
        (self.exhausted())
            .then(|| ProbeEnd::Stopped(after_entry(&self.bucket, S::key(object), false).last_key))
    }

    /// A probe page of only tombstones costs one, like an empty listing page.
    fn probe_listed(&mut self, list: Listed<S::Object>) -> VisibleTurn<S, R> {
        if list.objects.is_empty() {
            self.budget = self.budget.saturating_sub(1);
        }
        let probe = self.probe.as_mut().ok_or(IoError::Unfinished)?;
        probe.objects = list.objects.into();
        probe.next = list.next;
        self.probe_next()
    }

    fn probe_decided(&mut self, object: S::Object, shown: bool) -> VisibleTurn<S, R> {
        match self.probe_stop(&object, shown) {
            Some(end) => self.probe_end(end),
            None => self.probe_next(),
        }
    }

    fn probe_end(&mut self, end: ProbeEnd) -> VisibleTurn<S, R> {
        let probe = self.probe.take().ok_or(IoError::Unfinished)?;
        let group = probe.group;
        match probe.purpose {
            ProbeFor::Hidden(hidden) => {
                match end {
                    ProbeEnd::Shown => {
                        self.page.prefixes.push(group.clone());
                        self.last = Some((group.clone(), true));
                        // A page the prefix fills ends here, and the next one starts past it.
                        if self.page.prefixes.len() >= self.max {
                            let next = after_entry(&self.bucket, &group, true);
                            return self.end_at(NextPage::After(next));
                        }
                    }
                    ProbeEnd::Empty => {}
                    ProbeEnd::Stopped(at) => {
                        let pending = Some((group, Some(at)));
                        return self.seal_end(&HiddenCursor { pending, ..hidden });
                    }
                }
                self.input.continuation_token = Some(after_entry(&self.bucket, &group, true));
                self.list_page()
            }
            ProbeFor::Entry(place) => match end {
                ProbeEnd::Shown => {
                    self.page.prefixes.push(group);
                    self.entry_done(place, true, 0)
                }
                // A prefix with no shown entry costs one, like any hidden entry.
                ProbeEnd::Empty => self.entry_done(place, false, 1),
                ProbeEnd::Stopped(at) => match self.after_last() {
                    Some(next) => self.end_at(next),
                    None => {
                        let hidden = HiddenCursor {
                            position: self.input.continuation_token.clone(),
                            pending: Some((group, Some(at))),
                        };
                        self.seal_end(&hidden)
                    }
                },
            },
        }
    }
}

impl<S, R> Operation for VisiblePageOperation<S, R>
where
    S: ListSource,
    R: ShowRule<Object = S::Object>,
{
    type Output = VisiblePage<S::Object>;
    type Error = VisibleError<R::Error, S::Error>;

    fn first(&mut self) -> VisibleTurn<S, R> {
        if self.max == 0 {
            return self.done();
        }
        if let Some(sealed) = self.opening.take() {
            self.step = VisibleStep::Opened;
            return Ok(Next::Call(
                Effect::Net(NetEffect::OpenPosition(sealed)).into(),
            ));
        }
        self.start()
    }

    fn next(&mut self, result: IoResult) -> VisibleTurn<S, R> {
        match std::mem::replace(&mut self.step, VisibleStep::Page) {
            VisibleStep::Opened => {
                let opened = match result.event()? {
                    Event::Net(NetEvent::PositionOpened(opened)) => opened,
                    _ => None,
                };
                let hidden = opened.and_then(|plain| postcard::from_bytes(&plain).ok());
                self.hidden = Some(hidden.ok_or(VisibleError::Unopened)?);
                self.start()
            }
            VisibleStep::Sealed => match result.event()? {
                Event::Net(NetEvent::PositionSealed(Some(sealed))) => {
                    self.end_at(NextPage::Sealed(cursor::position_text(&sealed)))
                }
                _ => Err(VisibleError::Cursor),
            },
            VisibleStep::Page => {
                let list = self.source.take(result)?;
                self.check_witness(Some((list, false)))
            }
            VisibleStep::Object(object, place) => {
                let shown = self.rule.answered(result)?;
                self.object_decided(object, place, shown.map_err(VisibleError::Shows)?)
            }
            VisibleStep::ProbePage => {
                let list = self.source.take(result)?;
                self.check_witness(Some((list, true)))
            }
            VisibleStep::ProbeObject => {
                let shown = self.rule.answered(result)?;
                let shown = shown.map_err(VisibleError::Shows)?;
                let probe = self.probe.as_mut().ok_or(IoError::Unfinished)?;
                let object = probe.current.take().ok_or(IoError::Unfinished)?;
                self.probe_decided(object, shown)
            }
            VisibleStep::Witness(listed) => self.witness_read(result.values()?, listed),
        }
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use ulid::Ulid;

    /// Pages handed to the operation as child outcomes.
    #[derive(Debug, PartialEq)]
    struct Pages;

    impl ListSource for Pages {
        type Object = String;
        type Error = IoError;

        fn call(&self, _: &ListBucketInput) -> IoCall {
            IoCall::Sync
        }

        fn take(&self, result: IoResult) -> Result<Listed<String>, ListFailure<IoError>> {
            let listed = result.child::<Listed<String>, IoError>()?;
            listed.map_err(ListFailure::Source)
        }

        fn key(object: &String) -> &str {
            object
        }
    }

    /// Shows keys that start with `shown/`, and no prefix named `closed/`.
    #[derive(Debug, PartialEq)]
    struct Keys;

    impl ShowRule for Keys {
        type Object = String;
        type Error = IoError;

        fn shows(&self, object: &String) -> Shown {
            Shown::Decided(object.starts_with("shown/"))
        }

        fn answered(&self, result: IoResult) -> Result<Result<bool, IoError>, IoError> {
            result.child::<bool, IoError>()
        }

        fn groups(&self, prefix: &str) -> bool {
            prefix != "closed/"
        }
    }

    fn input(max_keys: usize) -> ListBucketInput {
        ListBucketInput {
            bucket: "b".to_string(),
            group_id: Ulid::from_bytes([1; 16]),
            continuation_token: None,
            max_keys: Some(max_keys),
            prefix: None,
            delimiter: Some("/".to_string()),
            start_after: None,
        }
    }

    fn page(objects: &[&str], prefixes: &[&str], more: bool) -> IoResult {
        let listed: Result<Listed<String>, IoError> = Ok(Listed {
            objects: objects.iter().map(ToString::to_string).collect(),
            prefixes: prefixes.iter().map(ToString::to_string).collect(),
            next: more.then(|| after_entry("b", "more", false)),
        });
        IoResult::Child(ChildOutcome::new(listed))
    }

    /// Runs `steps` on a stack far too small for one frame per hidden entry.
    fn on_small_stack(steps: impl FnOnce() + Send + 'static) {
        let thread = std::thread::Builder::new().stack_size(256 * 1024);
        thread.spawn(steps).unwrap().join().unwrap();
    }

    /// The call that seals `hidden` before a page ends there.
    fn sealing(hidden: &HiddenCursor) -> VisibleTurn<Pages, Keys> {
        let position = postcard::to_allocvec(hidden).unwrap();
        Ok(Next::Call(
            Effect::Net(NetEffect::SealPosition(position)).into(),
        ))
    }

    /// The page a sealed answer ends, with the cursor that answer names.
    fn sealed_end(list: &mut VisiblePageOperation<Pages, Keys>) -> VisiblePage<String> {
        let sealed = vec![cursor::SEALED_POSITION, 7];
        let answer = Event::Net(NetEvent::PositionSealed(Some(sealed.clone())));
        let Ok(Next::Done(found)) = list.next(IoResult::Event(Box::new(answer))) else {
            panic!("the sealed cursor ends the page");
        };
        let text = cursor::position_text(&sealed);
        assert_eq!(found.next, Some(NextPage::Sealed(text)));
        found
    }

    #[test]
    fn sealed_cursor_resumes() {
        let hidden = HiddenCursor {
            position: Some(after_entry("b", "k", false)),
            pending: None,
        };
        let sealed = vec![cursor::SEALED_POSITION, 9];
        let list = VisiblePageOperation::new(Pages, Keys, input(5), None);
        let mut list = list.opening(sealed.clone());
        let open = Ok(Next::Call(
            Effect::Net(NetEffect::OpenPosition(sealed)).into(),
        ));
        assert_eq!(list.first(), open);
        let plain = postcard::to_allocvec(&hidden).unwrap();
        let opened = Event::Net(NetEvent::PositionOpened(Some(plain)));
        assert_eq!(
            list.next(IoResult::Event(Box::new(opened))),
            Ok(Next::Call(IoCall::Sync))
        );
        assert_eq!(list.input.continuation_token, hidden.position);
        let mut foreign = VisiblePageOperation::new(Pages, Keys, input(5), None).opening(vec![1]);
        foreign.first().unwrap();
        let unopened = Event::Net(NetEvent::PositionOpened(None));
        let answer = foreign.next(IoResult::Event(Box::new(unopened)));
        assert_eq!(answer, Err(VisibleError::Unopened));
    }

    fn hidden_run() -> Vec<String> {
        (0..=SCAN_BUDGET)
            .map(|index| format!("open/{index:06}"))
            .collect()
    }

    #[test]
    fn hidden_run_flat() {
        on_small_stack(|| {
            let keys = hidden_run();
            let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
            let mut list = VisiblePageOperation::new(Pages, Keys, input(5), None);
            list.first().unwrap();
            let hidden = HiddenCursor {
                position: Some(after_entry("b", "open/000999", false)),
                pending: None,
            };
            assert_eq!(list.next(page(&keys, &[], false)), sealing(&hidden));
            let found = sealed_end(&mut list);
            assert!(found.objects.is_empty());
        });
    }

    #[test]
    fn hidden_probe_flat() {
        on_small_stack(|| {
            let keys = hidden_run();
            let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
            let mut list = VisiblePageOperation::new(Pages, Keys, input(5), None);
            list.first().unwrap();
            list.next(page(&[], &["open/"], false)).unwrap();
            let at = after_entry("b", "open/000999", false).last_key;
            let hidden = HiddenCursor {
                position: None,
                pending: Some(("open/".to_string(), Some(at))),
            };
            assert_eq!(list.next(page(&keys, &[], false)), sealing(&hidden));
            let found = sealed_end(&mut list);
            assert!(found.prefixes.is_empty());
        });
    }

    #[test]
    fn hidden_keys_skipped() {
        let mut list = VisiblePageOperation::new(Pages, Keys, input(5), None);
        list.first().unwrap();
        let Ok(Next::Done(found)) = list.next(page(&["a", "shown/b"], &[], false)) else {
            panic!("the page ends");
        };
        assert_eq!(found.objects, ["shown/b"]);
        assert_eq!(found.next, None);
    }

    #[test]
    fn group_needs_entry() {
        let mut list = VisiblePageOperation::new(Pages, Keys, input(5), None);
        list.first().unwrap();
        let probing = list.next(page(&[], &["closed/", "shown/"], false)).unwrap();
        assert!(matches!(probing, Next::Call(IoCall::Sync)));
        let Ok(Next::Done(found)) = list.next(page(&["shown/x"], &[], false)) else {
            panic!("the page ends");
        };
        assert_eq!(found.prefixes, ["shown/"]);
    }

    #[test]
    fn full_page_continues() {
        let mut list = VisiblePageOperation::new(Pages, Keys, input(1), None);
        list.first().unwrap();
        let Ok(Next::Done(found)) = list.next(page(&["shown/a", "shown/b"], &[], false)) else {
            panic!("the page ends");
        };
        let expected = after_entry("b", "shown/a", false);
        assert_eq!(found.next, Some(NextPage::After(expected)));
    }

    #[test]
    fn zero_limit_empty() {
        let mut list = VisiblePageOperation::new(Pages, Keys, input(0), None);
        assert_eq!(list.first(), Ok(Next::Done(VisiblePage::default())));
    }

    #[test]
    fn tombstone_pages_charged() {
        // Pages of only delete markers spend the budget, so a long run of them seals a cursor.
        let mut list = VisiblePageOperation::new(Pages, Keys, input(5), None);
        list.budget = 2;
        list.first().unwrap();
        assert_eq!(
            list.next(page(&[], &[], true)),
            Ok(Next::Call(IoCall::Sync))
        );
        let hidden = HiddenCursor {
            position: Some(after_entry("b", "more", false)),
            pending: None,
        };
        assert_eq!(list.next(page(&[], &[], true)), sealing(&hidden));
        assert!(sealed_end(&mut list).objects.is_empty());
    }

    #[test]
    fn probe_tombstones_charged() {
        // An empty probe page costs one, and a spent budget keeps the probe's place.
        let mut list = VisiblePageOperation::new(Pages, Keys, input(5), None);
        list.budget = 2;
        list.first().unwrap();
        list.next(page(&[], &["open/"], false)).unwrap();
        assert_eq!(
            list.next(page(&[], &[], true)),
            Ok(Next::Call(IoCall::Sync))
        );
        let at = after_entry("b", "more", false).last_key;
        let hidden = HiddenCursor {
            position: None,
            pending: Some(("open/".to_string(), Some(at))),
        };
        assert_eq!(list.next(page(&[], &[], true)), sealing(&hidden));
    }

    #[test]
    fn empty_prefix_costs() {
        // A prefix whose probe found nothing shown costs like a hidden entry.
        let mut list = VisiblePageOperation::new(Pages, Keys, input(5), None);
        list.budget = 2;
        list.first().unwrap();
        list.next(page(&[], &["open/", "shown/"], false)).unwrap();
        let hidden = HiddenCursor {
            position: Some(after_entry("b", "open/", true)),
            pending: None,
        };
        assert_eq!(list.next(page(&[], &[], false)), sealing(&hidden));
    }

    #[test]
    fn deadline_seals_cursor() {
        // A passed deadline ends the page at a resumable cursor, never at a false end.
        let list = VisiblePageOperation::new(Pages, Keys, input(5), None);
        let mut list = list.with_deadline(Some(10));
        list.stamp(5);
        list.first().unwrap();
        list.stamp(10);
        let hidden = HiddenCursor {
            position: Some(after_entry("b", "a", false)),
            pending: None,
        };
        assert_eq!(list.next(page(&["a", "b"], &[], false)), sealing(&hidden));
        let found = sealed_end(&mut list);
        assert!(!found.stale);
        // Shown entries end the page after the last of them instead.
        let list = VisiblePageOperation::new(Pages, Keys, input(5), None);
        let mut list = list.with_deadline(Some(10));
        list.stamp(11);
        list.first().unwrap();
        let Ok(Next::Done(found)) = list.next(page(&["shown/a", "z"], &[], false)) else {
            panic!("the page ends after its shown entry");
        };
        let expected = after_entry("b", "shown/a", false);
        assert_eq!(found.next, Some(NextPage::After(expected)));
    }

    fn head_row(life_id: Option<Ulid>, version: u8) -> Option<Value> {
        let head = CurrentVersionPointer::new(Ulid::from_bytes([version; 16])).with_life(life_id);
        Some(head.to_bytes().unwrap().into())
    }

    #[test]
    fn witness_guards_slices() {
        // The witness is read before the first page and after each one; a change discards it.
        let life = Ulid::from_bytes([3; 16]);
        let witness = SnapshotWitness::Head {
            key: "d/".to_string(),
            life_id: life,
        };
        let list = VisiblePageOperation::new(Pages, Keys, input(5), None);
        let mut list = list.with_witness(witness);
        let head = BlobHeadKey::new("b", "d/").to_bytes().unwrap();
        let read = IoCall::Read(vec![(BLOB_HEAD_KEYSPACE.to_string(), head.into())]);
        assert_eq!(list.first(), Ok(Next::Call(read)));
        let held = IoResult::Values(vec![head_row(Some(life), 1)]);
        assert_eq!(list.next(held), Ok(Next::Call(IoCall::Sync)));
        let turn = list.next(page(&["shown/a"], &[], false));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
        let moved = IoResult::Values(vec![head_row(Some(Ulid::from_bytes([4; 16])), 1)]);
        let Ok(Next::Done(found)) = list.next(moved) else {
            panic!("a changed witness ends the slice");
        };
        assert!(found.stale);
        assert!(found.objects.is_empty());
    }

    #[test]
    fn staged_witness_holds() {
        // An unpublished name holds while its predecessor is unchanged and its token is current.
        let token = Ulid::from_bytes([5; 16]);
        let marker = Ulid::from_bytes([1; 16]);
        let witness = SnapshotWitness::StagedPredecessor {
            key: "d/a".to_string(),
            expected_predecessor: Some(marker),
            watch_token: Some(token),
        };
        assert_eq!(witness.reads("b").map(|reads| reads.len()), Some(2));
        let watch = |token: Ulid| Some(Value::from(token.to_bytes().to_vec()));
        assert!(witness.holds(&[head_row(None, 1), watch(token)]));
        assert!(!witness.holds(&[head_row(None, 1), watch(marker)]));
        assert!(!witness.holds(&[head_row(None, 1), None]));
        assert!(!witness.holds(&[head_row(Some(token), 1), watch(token)]));
        assert!(!witness.holds(&[head_row(None, 2), watch(token)]));
        let absent = SnapshotWitness::StagedPredecessor {
            key: "d/a".to_string(),
            expected_predecessor: None,
            watch_token: None,
        };
        assert!(absent.holds(&[None]));
        assert!(!absent.holds(&[head_row(None, 1)]));
    }

    #[test]
    fn tells_sealed_markers() {
        // A sealed cursor has its shape, also one sealed elsewhere, and a key that merely starts
        // with the mark is no sealed cursor.
        let cursor = aruna_runner::position::seal_cursor(&HiddenCursor::default()).unwrap();
        assert!(is_sealed(&cursor));
        let foreign = format!("~{}", cursor::encode([0xFF; 64]));
        assert!(is_sealed(&foreign));
        assert!(!is_sealed("~notes.txt"));
        assert!(!is_sealed("plain"));
    }
}
