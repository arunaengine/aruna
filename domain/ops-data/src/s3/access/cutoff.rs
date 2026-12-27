//! Deletes this node's S3 credentials, and revokes its share links, made before a live cutoff
//! of their owner.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{SHARE_LINK_KEYSPACE, USER_ACCESS_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{PrefixPages, read_row};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::storage::blob::UserAccess;
use aruna_core::structs::storage::share::ShareLink;
use thiserror::Error;
use ulid::Ulid;

use super::revoke::{RevokeUserError, RevokeUserOperation};

/// Credentials or links read per storage page.
const PAGE: usize = 256;

#[derive(Clone, Debug, PartialEq)]
pub struct CutoffSweepConfig {
    pub realm_id: RealmId,
    pub node_id: NodeId,
    /// Unix seconds the cutoffs are judged at.
    pub now: u64,
}

#[derive(Debug, Error, PartialEq)]
pub enum CutoffSweepError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error("credential revocation failed: {0}")]
    Revocation(String),
    #[error("cutoff sweep failed: {0}")]
    Io(IoError),
}

impl From<IoError> for CutoffSweepError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => Self::Storage(error),
            other => Self::Io(other),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SweepState {
    ReadConfig,
    Scan,
    Revoke,
    ScanLinks,
    CloseLinks,
}

/// Revokes, one at a time, each credential this node issued before its owner's live cutoff, then
/// closes such share links, a page at a time. The output counts the revoked credentials.
#[derive(Debug, PartialEq)]
pub struct CutoffSweepOperation {
    config: CutoffSweepConfig,
    state: SweepState,
    cutoffs: Option<RealmConfigDocument>,
    pending: Vec<String>,
    pages: PrefixPages,
    links: PrefixPages,
    revoked: usize,
}

impl CutoffSweepOperation {
    pub fn new(config: CutoffSweepConfig) -> Self {
        Self {
            config,
            state: SweepState::ReadConfig,
            cutoffs: None,
            pending: Vec::new(),
            pages: PrefixPages::new(USER_ACCESS_KEYSPACE, Vec::new(), PAGE),
            links: PrefixPages::new(SHARE_LINK_KEYSPACE, Vec::new(), PAGE),
            revoked: 0,
        }
    }

    /// Whether this node issued the credential before a live cutoff of its owner.
    fn cut_off(&self, access: &UserAccess) -> bool {
        let issued = Ulid::from_string(&access.access_key).map_or(0, |id| id.timestamp_ms() / 1000);
        let cutoff = (self.cutoffs.as_ref())
            .and_then(|config| config.user_cutoff(&access.user_identity, self.config.now));
        access.issued_by == *self.config.node_id.as_bytes()
            && cutoff.is_some_and(|cutoff| issued < cutoff)
    }

    fn handle_config(&mut self, result: IoResult) -> Result<Next<usize>, CutoffSweepError> {
        let Some(bytes) = result.value()? else {
            return Ok(Next::Done(0));
        };
        self.cutoffs = Some(RealmConfigDocument::from_bytes(&bytes)?);
        self.state = SweepState::Scan;
        Ok(Next::Call(self.pages.call()))
    }

    fn handle_page(&mut self, result: IoResult) -> Result<Next<usize>, CutoffSweepError> {
        for (_, value) in self.pages.take(result)? {
            let access = UserAccess::from_bytes(&value)?;
            if self.cut_off(&access) {
                self.pending.push(access.access_key);
            }
        }
        Ok(self.advance())
    }

    fn advance(&mut self) -> Next<usize> {
        if let Some(access_key) = self.pending.pop() {
            self.state = SweepState::Revoke;
            let revoke = RevokeUserOperation::new(access_key);
            return Next::Call(IoCall::child(revoke));
        }
        if self.pages.done() {
            return self.next_links();
        }
        self.state = SweepState::Scan;
        Next::Call(self.pages.call())
    }

    fn next_links(&mut self) -> Next<usize> {
        if self.links.done() {
            return Next::Done(self.revoked);
        }
        self.state = SweepState::ScanLinks;
        Next::Call(self.links.call())
    }

    /// The links are stored as revoked, so they stay closed after the cutoff aged out.
    fn handle_links(&mut self, result: IoResult) -> Result<Next<usize>, CutoffSweepError> {
        let now = self.config.now;
        let mut writes = Vec::new();
        for (key, value) in self.links.take(result)? {
            // A link in an older form opens nowhere and must not keep the others open.
            let Ok(link) = ShareLink::from_bytes(&value) else {
                continue;
            };
            let cutoff = (self.cutoffs.as_ref())
                .and_then(|config| config.user_cutoff(&link.created_by, now));
            if link.active(now) && link.cut_off(cutoff) {
                let ended = ShareLink {
                    revoked_at: Some(now),
                    ..link
                };
                writes.push((SHARE_LINK_KEYSPACE, key, ended.to_bytes()?.into()));
            }
        }
        if writes.is_empty() {
            return Ok(self.next_links());
        }
        self.state = SweepState::CloseLinks;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    /// A credential deleted since the page was read is already gone, which is what the sweep
    /// wants.
    fn handle_revoked(&mut self, result: IoResult) -> Result<Next<usize>, CutoffSweepError> {
        match result.child::<UserAccess, RevokeUserError>()? {
            Ok(_) | Err(RevokeUserError::NotFound) => {}
            Err(error) => return Err(CutoffSweepError::Revocation(error.to_string())),
        }
        self.revoked += 1;
        Ok(self.advance())
    }
}

impl Operation for CutoffSweepOperation {
    type Output = usize;
    type Error = CutoffSweepError;

    /// Only a revoke changes a stored link, and it ends the link as this sweep does.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<usize>, CutoffSweepError> {
        let target = DocumentTarget::RealmConfig {
            realm_id: self.config.realm_id,
        };
        let read = read_row(target.storage_keyspace(), target.storage_key());
        Ok(Next::Call(read))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<usize>, CutoffSweepError> {
        match self.state {
            SweepState::ReadConfig => self.handle_config(result),
            SweepState::Scan => self.handle_page(result),
            SweepState::Revoke => self.handle_revoked(result),
            SweepState::ScanLinks => self.handle_links(result),
            SweepState::CloseLinks => {
                result.done()?;
                Ok(self.next_links())
            }
        }
    }
}

#[cfg(test)]
#[path = "cutoff_tests.rs"]
mod tests;
