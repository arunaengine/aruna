//! Checks that a member reads the sources its references of a range point to, before it
//! completes a transfer: one live reference of each source root has to answer.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// One pass reads bounded pages of the range's inventory and ends at a source that is down.
// Once every root recorded for the set answered, no further page is read.

use crate::connectors::resolver::{ResolveBindingInput, ResolveBindingOperation};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, IterEnd, IterStart, StagingSourceEffect, StorageEffect};
use aruna_core::errors::{ConversionError, SourceResolutionError, StagingSourceError};
use aruna_core::events::StagingSourceEvent;
use aruna_core::keyspaces::{BLOB_VERSIONS_KEYSPACE, INVENTORY_KEYSPACE, SOURCE_ROOT_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::rows::PrefixPages;
use aruna_core::structs::execution::source_access::ResolvedSourceAccess;
use aruna_core::structs::execution::staging::VersionSourceBinding;
use aruna_core::structs::storage::blob::{BlobVersion, VersionKey};
use aruna_core::structs::storage::distribution::KeyRange;
use aruna_core::structs::storage::distribution::inventory::{
    Entry, Position, VersionEntry, range_interval,
};
use aruna_core::structs::storage::distribution::source_root::{RootEntry, SourceRoot};
use aruna_core::structs::storage::origin::public_source_url;
use aruna_core::types::GroupId;
use thiserror::Error;
use ulid::Ulid;

/// Rows one page reads; a set has few roots, so one page of them is typical.
const PAGE_ROWS: usize = 256;
const PAGE_BYTES: usize = 1 << 20;
/// Inventory pages one pass reads, and references it asks for, at most.
const MAX_PAGES: usize = 64;
const MAX_PROBES: usize = 32;

/// Where an open sweep goes on: the last inventory row it is done with, the roots that
/// answered, and why each other root's last asked reference did not.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Sweep {
    pub after: Option<Vec<u8>>,
    pub answered: BTreeSet<[u8; 32]>,
    pub failed: BTreeMap<[u8; 32], Failure>,
    /// The sweep ended and every source answered; its transfer asks no more.
    pub readable: bool,
}

/// Why a reference did not answer, naming its source; `lasting` when asking again is no use.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Failure {
    pub reason: String,
    pub lasting: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootsOutcome {
    /// The pass ended early; the next pass goes on from the sweep.
    Continue(Sweep),
    /// No reference of a source in the range can be read here, with the reason.
    Refused(String),
    /// Every source the range's references point to answered.
    Readable,
}

#[derive(Debug, Error, PartialEq)]
pub enum RootsError {
    #[error(transparent)]
    Io(#[from] IoError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error("checking source roots did not finish")]
    NotFinished,
}

/// Whether this node reads the sources of the references it holds in one range right now. A
/// root answers through any of its references, so one lost source object refuses nothing.
#[derive(Debug, PartialEq)]
pub struct RootsCheckOperation {
    group_id: GroupId,
    bucket: String,
    bounds: (Vec<u8>, Vec<u8>),
    sweep: Sweep,
    state: State,
    roots: PrefixPages,
    /// The roots recorded for the set that have not answered yet.
    open: BTreeMap<[u8; 32], SourceRoot>,
    /// The inventory rows of the page's references, until their versions are read.
    page: Vec<Vec<u8>>,
    queue: VecDeque<Held>,
    asked: Option<Held>,
    last: Option<Vec<u8>>,
    more: bool,
    pages: usize,
    probes: usize,
}

/// What the pending call of a pass answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum State {
    Roots,
    Rows,
    Versions,
    Resolve,
    Head,
}

/// A reference held in the range: its inventory row, and its source with the root's digest.
#[derive(Debug, PartialEq)]
struct Held {
    row: Vec<u8>,
    source: VersionSourceBinding,
    digest: [u8; 32],
}

type RootsNext = Result<Next<RootsOutcome>, RootsError>;

impl Operation for RootsCheckOperation {
    type Output = RootsOutcome;
    type Error = RootsError;

    fn first(&mut self) -> RootsNext {
        Ok(Next::Call(self.roots.call()))
    }

    fn next(&mut self, result: IoResult) -> RootsNext {
        match self.state {
            State::Roots => {
                for (_, value) in self.roots.take(result)? {
                    let root = SourceRoot::from_bytes(&value)?;
                    let digest = root.digest()?;
                    if !self.sweep.answered.contains(&digest) {
                        self.open.insert(digest, root);
                    }
                }
                match self.roots.done() {
                    true => self.advance(),
                    false => Ok(Next::Call(self.roots.call())),
                }
            }
            State::Rows => self.rows_read(result),
            State::Versions => self.versions_read(result),
            State::Resolve => {
                match result.child::<ResolvedSourceAccess, SourceResolutionError>()? {
                    Ok(access) => {
                        self.state = State::Head;
                        let head = StagingSourceEffect::Head { access };
                        Ok(Next::Call(IoCall::staging(head)))
                    }
                    Err(error) => {
                        let passes = matches!(error, SourceResolutionError::StorageError(_));
                        self.unread(&error, !passes)
                    }
                }
            }
            State::Head => match result.staging()? {
                StagingSourceEvent::HeadResult { .. } => self.answered(),
                StagingSourceEvent::Error { error } => self.unread(&error, lasting(&error)),
                other => {
                    let (expected, got) = ("the head of a source", other.label());
                    Err(IoError::Unexpected { expected, got }.into())
                }
            },
        }
    }
}

impl RootsCheckOperation {
    /// Goes on from `sweep`, or starts a new sweep of `range` in the group's `bucket`.
    pub fn new(
        (set_id, group_id): (Ulid, GroupId),
        bucket: &str,
        range: &KeyRange,
        sweep: Option<Sweep>,
    ) -> Self {
        let roots = set_id.to_bytes().to_vec();
        Self {
            group_id,
            bucket: bucket.to_string(),
            bounds: range_interval(set_id, &range.lower, range.upper.as_deref()),
            sweep: sweep.unwrap_or_default(),
            state: State::Roots,
            roots: PrefixPages::new(SOURCE_ROOT_KEYSPACE, roots, PAGE_ROWS),
            open: BTreeMap::new(),
            page: Vec::new(),
            queue: VecDeque::new(),
            asked: None,
            last: None,
            more: true,
            pages: 0,
            probes: 0,
        }
    }

    fn paused(&mut self) -> RootsNext {
        let sweep = std::mem::take(&mut self.sweep);
        Ok(Next::Done(RootsOutcome::Continue(sweep)))
    }

    /// Asks the next reference whose root has not answered, else reads the next page.
    fn advance(&mut self) -> RootsNext {
        while let Some(held) = self.queue.pop_front() {
            if self.sweep.answered.contains(&held.digest) {
                continue;
            }
            if self.probes == MAX_PROBES {
                return self.paused();
            }
            self.probes += 1;
            self.sweep.after = Some(held.row.clone());
            let input = ResolveBindingInput {
                source: held.source.clone(),
                group_id: Some(self.group_id),
            };
            self.asked = Some(held);
            self.state = State::Resolve;
            let resolve = ResolveBindingOperation::new(input);
            return Ok(Next::Call(IoCall::child(resolve)));
        }
        if let Some(last) = self.last.take() {
            self.sweep.after = Some(last);
        }
        if self.open.is_empty() || !self.more {
            return Ok(Next::Done(self.verdict()));
        }
        if self.pages == MAX_PAGES {
            return self.paused();
        }
        self.pages += 1;
        self.state = State::Rows;
        let (start, end) = self.bounds.clone();
        let page = StorageEffect::IterRange {
            key_space: INVENTORY_KEYSPACE,
            start: match self.sweep.after.clone() {
                Some(after) => IterStart::After(after.into()),
                None => IterStart::At(start.into()),
            },
            end: IterEnd::Before(end.into()),
            limit: PAGE_ROWS,
            max_bytes: PAGE_BYTES,
            txn_id: None,
        };
        Ok(Next::Call(Effect::Storage(page).into()))
    }

    /// Reads the versions of the page's references.
    fn rows_read(&mut self, result: IoResult) -> RootsNext {
        let (rows, next) = result.page()?;
        self.more = next.is_some();
        self.last = rows.last().map(|(row, _)| row.to_vec());
        let mut reads = Vec::new();
        for (row, value) in rows {
            let position = Position::decode(&row)?;
            if let Entry::Version { version_id, .. } = position.entry
                && VersionEntry::from_bytes(&value)?.referenced
            {
                let version = VersionKey::new(&self.bucket, position.key, version_id);
                reads.push((BLOB_VERSIONS_KEYSPACE, version.to_bytes()?.into()));
                self.page.push(row.to_vec());
            }
        }
        self.state = State::Versions;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    /// Queues the references with an external source; native and device-local ones have no root.
    fn versions_read(&mut self, result: IoResult) -> RootsNext {
        let page = std::mem::take(&mut self.page);
        for (row, value) in page.into_iter().zip(result.values()?) {
            let Some(value) = value else {
                continue;
            };
            let version = BlobVersion::from_bytes(&value)?;
            let Some(source) = version.source_binding() else {
                continue;
            };
            let Some(digest) = RootEntry::normalized(source).descriptor.root else {
                continue;
            };
            let root = self.open.get(&digest);
            let full = root.map(|root| RootEntry::hydrate(source, root));
            let full = full.transpose()?.flatten();
            let source = full.unwrap_or_else(|| source.clone());
            self.queue.push_back(Held {
                row,
                source,
                digest,
            });
        }
        self.advance()
    }

    fn answered(&mut self) -> RootsNext {
        let held = self.asked.take().ok_or(RootsError::NotFinished)?;
        self.open.remove(&held.digest);
        self.sweep.failed.remove(&held.digest);
        self.sweep.answered.insert(held.digest);
        self.advance()
    }

    /// Notes why a reference's source did not answer. An outage ends the pass, so a pass waits
    /// for one source that is down at most; the next one asks another reference of the root.
    fn unread(&mut self, error: &dyn std::fmt::Display, lasting: bool) -> RootsNext {
        let held = self.asked.take().ok_or(RootsError::NotFinished)?;
        let descriptor = &held.source.descriptor;
        let address = public_source_url(descriptor);
        let address = address.unwrap_or_else(|| descriptor.source_path.clone());
        let reason = format!("{} source {address}: {error}", descriptor.kind);
        // An outage stays noted until the root answers or the sweep starts over.
        if !lasting || !self.sweep.failed.contains_key(&held.digest) {
            let failure = Failure { reason, lasting };
            self.sweep.failed.insert(held.digest, failure);
        }
        match lasting {
            true => self.advance(),
            false => self.paused(),
        }
    }

    /// The end of a sweep; sources that were only down are asked again from its start.
    fn verdict(&self) -> RootsOutcome {
        let mut failed = self.sweep.failed.values();
        match failed.find(|failure| failure.lasting) {
            Some(failure) => RootsOutcome::Refused(failure.reason.clone()),
            None if !self.sweep.failed.is_empty() => RootsOutcome::Continue(Sweep::default()),
            None => RootsOutcome::Readable,
        }
    }
}

/// Whether a source stays unreadable without a change; a failure of its server may pass.
fn lasting(error: &StagingSourceError) -> bool {
    matches!(
        error,
        StagingSourceError::NotFound
            | StagingSourceError::AccessDenied
            | StagingSourceError::UnsupportedKind(_)
            | StagingSourceError::MissingSetting(_)
            | StagingSourceError::EgressDenied(_)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connectors::root_record::compact_version;
    use crate::distribution::inventory::entry_of;
    use crate::distribution::test_store::range;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::events::Event;
    use aruna_core::structs::execution::source_connector::SourceConnectorKind;
    use aruna_core::structs::execution::staging::{PortableSourceDescriptor, StagingStrategy};
    use aruna_core::structs::storage::distribution::OriginalEpoch;
    use aruna_core::structs::storage::distribution::inventory::version_position;
    use aruna_core::types::{Key, Value};
    use aruna_test_harness::staging::sized_source;
    use std::collections::HashMap;
    use std::time::SystemTime;

    const SET: Ulid = Ulid::from_bytes([7; 16]);
    const GROUP: Ulid = Ulid::from_bytes([8; 16]);

    /// One reference of `key` as a member stores it, below the source bucket `bucket`.
    struct Stored {
        row: (Key, Value),
        version: VersionKey,
        value: Value,
        source: VersionSourceBinding,
        root: SourceRoot,
    }

    fn stored(key: &str, bucket: &str) -> Stored {
        let source = VersionSourceBinding {
            strategy: StagingStrategy::Reference,
            descriptor: PortableSourceDescriptor {
                kind: SourceConnectorKind::S3,
                public_config: HashMap::from([
                    ("endpoint".to_string(), "https://s3.example.org".to_string()),
                    ("bucket".to_string(), bucket.to_string()),
                ]),
                source_path: key.to_string(),
                version_selector: Some("version:v1".to_string()),
                capabilities: Vec::new(),
                origin_node_id: None,
                namespace: None,
                root: None,
            },
            connector_id: None,
            mirrors: Vec::new(),
        };
        let (now, metadata) = (SystemTime::UNIX_EPOCH, sized_source(4, None));
        let version =
            BlobVersion::reference(source.clone(), metadata, now, Default::default(), now);
        let version_id = Ulid::from_bytes([3; 16]);
        let row = version_position(SET, key, OriginalEpoch(1), 1, version_id);
        let entry = entry_of(&version, 4).to_bytes().unwrap();
        let (compact, root) = compact_version(version).unwrap();
        Stored {
            row: (row.into(), entry.into()),
            version: VersionKey::new("bucket", key, version_id),
            value: compact.to_bytes().unwrap().into(),
            source,
            root: root.unwrap(),
        }
    }

    fn check(sweep: Option<Sweep>) -> RootsCheckOperation {
        RootsCheckOperation::new((SET, GROUP), "bucket", &range(1, "", None), sweep)
    }

    fn roots_call(after: Option<Key>) -> RootsNext {
        Ok(Next::Call(IoCall::Page {
            space: SOURCE_ROOT_KEYSPACE,
            prefix: SET.to_bytes().to_vec().into(),
            after,
            limit: PAGE_ROWS,
        }))
    }

    fn rows_call(after: Option<Key>) -> RootsNext {
        let (start, end) = range_interval(SET, "", None);
        let page = StorageEffect::IterRange {
            key_space: INVENTORY_KEYSPACE,
            start: after.map_or(IterStart::At(start.into()), IterStart::After),
            end: IterEnd::Before(end.into()),
            limit: PAGE_ROWS,
            max_bytes: PAGE_BYTES,
            txn_id: None,
        };
        Ok(Next::Call(Effect::Storage(page).into()))
    }

    /// The call that asks for `held`: its whole binding, version selector included, is resolved.
    fn ask_call(held: &Stored) -> RootsNext {
        let input = ResolveBindingInput {
            source: held.source.clone(),
            group_id: Some(GROUP),
        };
        let resolve = ResolveBindingOperation::new(input);
        Ok(Next::Call(IoCall::child(resolve)))
    }

    fn page(rows: Vec<(Key, Value)>, next: Option<Key>) -> IoResult {
        IoResult::Page { rows, next }
    }

    fn roots(held: &[&Stored]) -> IoResult {
        let rows = held.iter().map(|held| {
            let key = held.root.digest().unwrap().to_vec();
            (key.into(), held.root.to_bytes().unwrap().into())
        });
        page(rows.collect(), None)
    }

    /// Answers a read of inventory rows with `held`, then the read of their versions.
    fn read_page(
        operation: &mut RootsCheckOperation,
        held: &[&Stored],
        next: Option<Key>,
    ) -> RootsNext {
        let rows = held.iter().map(|held| held.row.clone()).collect();
        let reads = held.iter().map(|held| {
            let key = held.version.to_bytes().unwrap();
            (BLOB_VERSIONS_KEYSPACE, Key::from(key))
        });
        let versions = Ok(Next::Call(IoCall::Read(reads.collect())));
        assert_eq!(operation.next(page(rows, next)), versions);
        let values = held.iter().map(|held| Some(held.value.clone()));
        operation.next(IoResult::Values(values.collect()))
    }

    /// Resolves the asked reference, then answers the head of its source.
    fn head(operation: &mut RootsCheckOperation, event: StagingSourceEvent) -> RootsNext {
        let access = ResolvedSourceAccess::OpenDal {
            kind: SourceConnectorKind::S3,
            config: HashMap::new(),
            path: "a".to_string(),
            version: Some("v1".to_string()),
        };
        let resolved = Ok::<_, SourceResolutionError>(access.clone());
        let head = IoCall::staging(StagingSourceEffect::Head { access });
        let asked = operation.next(IoResult::Child(ChildOutcome::new(resolved)));
        assert_eq!(asked, Ok(Next::Call(head)));
        operation.next(IoResult::Event(Box::new(Event::staging(event))))
    }

    fn served() -> StagingSourceEvent {
        StagingSourceEvent::HeadResult {
            metadata: sized_source(4, None),
        }
    }

    fn lost() -> StagingSourceEvent {
        StagingSourceEvent::Error {
            error: StagingSourceError::NotFound,
        }
    }

    fn down() -> StagingSourceEvent {
        StagingSourceEvent::Error {
            error: StagingSourceError::StatError("timed out".to_string()),
        }
    }

    // A source none of whose references answers refuses the member and is named.
    #[test]
    fn gone_source_refused() {
        let held = [stored("a.fa", "gone"), stored("b.fa", "gone")];
        let mut operation = check(None);
        assert_eq!(operation.first(), roots_call(None));
        assert_eq!(operation.next(roots(&[&held[0]])), rows_call(None));
        let asked = read_page(&mut operation, &[&held[0], &held[1]], None);
        assert_eq!(asked, ask_call(&held[0]));
        assert_eq!(head(&mut operation, lost()), ask_call(&held[1]));
        let reason = "s3 source https://s3.example.org/gone/a.fa: Staging source not found";
        let refused = Ok(Next::Done(RootsOutcome::Refused(reason.to_string())));
        assert_eq!(head(&mut operation, lost()), refused);

        // A source no connector of the group reads refuses the member too.
        let mut operation = check(None);
        operation.first().unwrap();
        operation.next(roots(&[&held[0]])).unwrap();
        read_page(&mut operation, &[&held[0]], None).unwrap();
        let unresolved = Err::<ResolvedSourceAccess, _>(SourceResolutionError::ResolveFailed);
        let refused = operation.next(IoResult::Child(ChildOutcome::new(unresolved)));
        assert!(matches!(refused, Ok(Next::Done(RootsOutcome::Refused(_)))));
    }

    // Each source is asked once through a live reference; once all answered, the walk ends.
    #[test]
    fn answering_sources_pass() {
        let held = [stored("a", "one"), stored("b", "one"), stored("c", "two")];
        let mut operation = check(None);
        operation.first().unwrap();
        operation.next(roots(&[&held[0], &held[2]])).unwrap();
        let all = [&held[0], &held[1], &held[2]];
        let asked = read_page(&mut operation, &all, Some(held[2].row.0.clone()));
        assert_eq!(asked, ask_call(&held[0]));
        assert_eq!(head(&mut operation, served()), ask_call(&held[2]));
        let readable = Ok(Next::Done(RootsOutcome::Readable));
        assert_eq!(head(&mut operation, served()), readable);
    }

    // One lost object refuses nothing while another reference of its source answers.
    #[test]
    fn lost_object_passes() {
        let held = [stored("a", "one"), stored("b", "one")];
        let mut operation = check(None);
        operation.first().unwrap();
        operation.next(roots(&[&held[0]])).unwrap();
        read_page(&mut operation, &[&held[0], &held[1]], None).unwrap();
        assert_eq!(head(&mut operation, lost()), ask_call(&held[1]));
        let readable = Ok(Next::Done(RootsOutcome::Readable));
        assert_eq!(head(&mut operation, served()), readable);
    }

    // An outage ends the pass without a refusal, and the source is asked again until it answers.
    #[test]
    fn outage_asks_again() {
        let held = stored("a", "one");
        let mut operation = check(None);
        operation.first().unwrap();
        operation.next(roots(&[&held])).unwrap();
        read_page(&mut operation, &[&held], None).unwrap();
        let Ok(Next::Done(RootsOutcome::Continue(sweep))) = head(&mut operation, down()) else {
            panic!("an outage is no refusal");
        };
        assert_eq!(sweep.after.as_deref(), Some(&*held.row.0));
        let failure = sweep.failed.values().next().unwrap();
        assert!(failure.reason.contains("timed out") && !failure.lasting);

        // No other reference of the source follows, so the next sweep starts over.
        let mut operation = check(Some(sweep));
        operation.first().unwrap();
        let after = Some(held.row.0.clone());
        assert_eq!(operation.next(roots(&[&held])), rows_call(after));
        let over = Ok(Next::Done(RootsOutcome::Continue(Sweep::default())));
        assert_eq!(read_page(&mut operation, &[], None), over);

        let mut operation = check(Some(Sweep::default()));
        operation.first().unwrap();
        operation.next(roots(&[&held])).unwrap();
        let asked = read_page(&mut operation, &[&held], None);
        assert_eq!(asked, ask_call(&held));
        let readable = Ok(Next::Done(RootsOutcome::Readable));
        assert_eq!(head(&mut operation, served()), readable);
    }

    // A lost object does not turn an earlier outage of the same source into a refusal.
    #[test]
    fn outage_outlives_loss() {
        let held = [stored("a", "one"), stored("b", "one")];
        let mut operation = check(None);
        operation.first().unwrap();
        operation.next(roots(&[&held[0]])).unwrap();
        read_page(&mut operation, &[&held[0]], Some(held[0].row.0.clone())).unwrap();
        let Ok(Next::Done(RootsOutcome::Continue(sweep))) = head(&mut operation, down()) else {
            panic!("an outage is no refusal");
        };
        let mut operation = check(Some(sweep));
        operation.first().unwrap();
        operation.next(roots(&[&held[0]])).unwrap();
        let asked = read_page(&mut operation, &[&held[1]], None);
        assert_eq!(asked, ask_call(&held[1]));
        let over = Ok(Next::Done(RootsOutcome::Continue(Sweep::default())));
        assert_eq!(head(&mut operation, lost()), over);
    }

    // Roots and inventory rows are read page by page; a pass out of pages goes on in the next.
    #[test]
    fn walk_reads_pages() {
        let (near, far) = (stored("a", "one"), stored("z", "two"));
        let mut operation = check(None);
        operation.first().unwrap();
        let cut = Key::from(vec![1]);
        let first = page(Vec::new(), Some(cut.clone()));
        assert_eq!(operation.next(first), roots_call(Some(cut)));
        operation.next(roots(&[&near, &far])).unwrap();
        let row = Some(near.row.0.clone());
        read_page(&mut operation, &[&near], row.clone()).unwrap();
        assert_eq!(head(&mut operation, served()), rows_call(row.clone()));
        for _ in 2..MAX_PAGES {
            let next = read_page(&mut operation, &[&near], row.clone());
            assert_eq!(next, rows_call(row.clone()));
        }
        let paused = read_page(&mut operation, &[&near], row.clone());
        let Ok(Next::Done(RootsOutcome::Continue(sweep))) = paused else {
            panic!("a pass reads a bounded number of pages");
        };

        let mut operation = check(Some(sweep));
        operation.first().unwrap();
        let resumed = operation.next(roots(&[&near, &far]));
        assert_eq!(resumed, rows_call(row));
        let asked = read_page(&mut operation, &[&far], None);
        assert_eq!(asked, ask_call(&far));
        let readable = Ok(Next::Done(RootsOutcome::Readable));
        assert_eq!(head(&mut operation, served()), readable);
    }

    // A set without external references reads no inventory, and a root left over from a
    // reclaimed range asks nothing.
    #[test]
    fn unused_root_passes() {
        let readable = Ok(Next::Done(RootsOutcome::Readable));
        let mut operation = check(None);
        operation.first().unwrap();
        assert_eq!(operation.next(roots(&[])), readable);

        let left = stored("a", "removed");
        let mut operation = check(None);
        operation.first().unwrap();
        assert_eq!(operation.next(roots(&[&left])), rows_call(None));
        assert_eq!(read_page(&mut operation, &[], None), readable);
    }
}
