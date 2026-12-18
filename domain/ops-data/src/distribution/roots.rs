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
use aruna_core::structs::execution::source_access::ResolvedSourceAccess;
use aruna_core::structs::execution::staging::VersionSourceBinding;
use aruna_core::structs::storage::blob::{BlobVersion, VersionKey};
use aruna_core::structs::storage::distribution::KeyRange;
use aruna_core::structs::storage::distribution::inventory::{
    Entry, Position, VersionEntry, range_interval,
};
use aruna_core::structs::storage::distribution::source_root::{RootEntry, SourceRoot};
use aruna_core::structs::storage::origin::public_source_url;
use aruna_core::types::{GroupId, Key};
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
    set_id: Ulid,
    group_id: GroupId,
    bucket: String,
    bounds: (Vec<u8>, Vec<u8>),
    sweep: Sweep,
    state: State,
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
        Ok(self.read_roots(None))
    }

    fn next(&mut self, result: IoResult) -> RootsNext {
        match self.state {
            State::Roots => {
                let (rows, next) = result.page()?;
                for (_, value) in rows {
                    let root = SourceRoot::from_bytes(&value)?;
                    let digest = root.digest()?;
                    if !self.sweep.answered.contains(&digest) {
                        self.open.insert(digest, root);
                    }
                }
                match next {
                    Some(after) => Ok(self.read_roots(Some(after))),
                    None => self.advance(),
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
        Self {
            set_id,
            group_id,
            bucket: bucket.to_string(),
            bounds: range_interval(set_id, &range.lower, range.upper.as_deref()),
            sweep: sweep.unwrap_or_default(),
            state: State::Roots,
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

    fn read_roots(&self, after: Option<Key>) -> Next<RootsOutcome> {
        Next::Call(IoCall::Page {
            space: SOURCE_ROOT_KEYSPACE,
            prefix: self.set_id.to_bytes().to_vec().into(),
            after,
            limit: PAGE_ROWS,
        })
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
        let failure = Failure { reason, lasting };
        self.sweep.failed.insert(held.digest, failure);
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
