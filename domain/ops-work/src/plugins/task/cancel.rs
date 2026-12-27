//! Cancels plugin task families: from the receiver through the holders in order, and by a
//! holder for the unfinished families of removed installs and of switched-off accounts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::sync::Arc;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::jobs::{JobRequest, JobResponse};
use aruna_core::keyspaces::{FAMILY_PROJECTION_KEYSPACE, FAMILY_RECORD_KEYSPACE};
use aruna_core::metadata::AuthToken;
use aruna_core::operation::Operation;
use aruna_core::placement::resolve_shard_holders;
use aruna_core::plugin_installs::InstallState;
use aruna_core::reducer::targets::InstallEntry;
use aruna_core::structs::execution::job::family::{
    CLOCK_MARGIN_MS, CancelAuthority, JobFamilyId, JobFamilyRecord, JobRecordEnvelope,
    JobRecordKind, LogicalJobSpec, LogicalJobState, SubmissionId,
};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::tagged;
use aruna_core::structs::execution::job::record_keys::kind_prefix;
use aruna_core::structs::execution::job::record_rows::{ProjectionCache, from_bytes};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use aruna_ops_identity::users::install_account::{read_user_call, read_user_result};
use tracing::warn;

use super::super::records::{ReadEntry, RecordError};
use super::super::rows::{StoreError, unexpected};
use crate::jobs::lifecycle::cancel::{
    CancelFamilyOperation, CancelRunsOperation, PublishCancelOperation,
};
use crate::jobs::lifecycle::fetch::PullFamilyOperation;
use crate::jobs::records::verify::FamilyView;
use crate::jobs::route::{JobRouteError, JobRouteOperation, JobRouteOutcome};

/// Projection rows one orphan pass reads per page.
const ORPHAN_PAGE: usize = 256;

fn account_auth(account: UserId) -> AuthContext {
    AuthContext {
        user_id: account,
        realm_id: account.realm_id,
        path_restrictions: None,
        session: None,
    }
}

#[derive(Debug, PartialEq)]
enum CancelPhase {
    Family,
    Holder(VecDeque<NodeId>),
    Pull,
    Local,
}

/// Cancels a task's family for its install account: published here when this node holds the
/// family, else asked of the holders in order and pulled here, so a launch admitted meanwhile
/// reads it; then its runs here stop. Answers whether a holder accepted, or the failed stop.
#[derive(Debug, PartialEq)]
pub struct CancelTask {
    config: Arc<RealmConfigDocument>,
    local: NodeId,
    task: (UserId, JobId, JobFamilyId),
    /// How many holders were asked; the last one is the one that accepted.
    asked: usize,
    accepted: bool,
    now_ms: u64,
    phase: CancelPhase,
}

type CancelNext = Result<Next<bool>, IoError>;

impl CancelTask {
    pub fn new(
        config: Arc<RealmConfigDocument>,
        local: NodeId,
        task: (UserId, JobId, JobFamilyId),
    ) -> Self {
        Self {
            config,
            local,
            task,
            asked: 0,
            accepted: false,
            now_ms: 0,
            phase: CancelPhase::Local,
        }
    }

    fn serving(&self) -> (NodeId, RealmId) {
        (self.local, self.config.realm_id)
    }

    fn ask_next(&mut self, mut holders: VecDeque<NodeId>) -> CancelNext {
        let Some(holder) = holders.pop_front() else {
            return self.stop_local();
        };
        let (account, alias, _) = self.task;
        let request = JobRequest::Cancel {
            auth_token: AuthToken::internal(account_auth(account)),
            job_id: alias,
        };
        let (local, realm_id) = self.serving();
        let route = JobRouteOperation::new(realm_id, local, alias, Some(request))
            .with_responder(Some(holder));
        self.asked += 1;
        self.phase = CancelPhase::Holder(holders);
        Ok(Next::Call(IoCall::child(route)))
    }

    /// Pulls the family from the holder that accepted, whose records hold the cancel.
    fn pull(&mut self) -> CancelNext {
        let family = self.task.2;
        let ids = (family.submission_id, Some(family.request_digest));
        let turn = self.asked.saturating_sub(1);
        let pull = PullFamilyOperation::new(&self.config, self.local, ids, self.now_ms, turn);
        let Some(pull) = pull else {
            return self.stop_local();
        };
        self.phase = CancelPhase::Pull;
        Ok(Next::Call(IoCall::child(pull)))
    }

    fn stop_local(&mut self) -> CancelNext {
        let stop = CancelRunsOperation::new(self.task.2, Some(self.serving()), self.now_ms);
        self.phase = CancelPhase::Local;
        Ok(Next::Call(IoCall::child(stop)))
    }
}

impl Operation for CancelTask {
    type Output = bool;
    type Error = IoError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> CancelNext {
        let (account, alias, family) = self.task;
        let Ok(placement) = self.config.family_placement(family.submission_id) else {
            return Ok(Next::Done(false));
        };
        let holders = resolve_shard_holders(&self.config, &placement);
        if !holders.contains(&self.local) {
            return self.ask_next(holders.into());
        }
        let auth = account_auth(account);
        let serving = Some(self.serving());
        let cancel = CancelFamilyOperation::new(&auth, alias, None, serving, self.now_ms);
        self.phase = CancelPhase::Family;
        Ok(Next::Call(IoCall::child(cancel)))
    }

    fn next(&mut self, result: IoResult) -> CancelNext {
        match std::mem::replace(&mut self.phase, CancelPhase::Local) {
            CancelPhase::Family => {
                let published = result.child::<Option<()>, JobRouteError>()?;
                self.accepted = matches!(published, Ok(Some(())));
                self.stop_local()
            }
            CancelPhase::Holder(holders) => {
                match result.child::<JobRouteOutcome, JobRouteError>()? {
                    Ok(JobRouteOutcome::Remote(JobResponse::Cancelled { .. })) => {
                        self.accepted = true;
                        self.pull()
                    }
                    _ => self.ask_next(holders),
                }
            }
            // After a failed pull the settle pass pulls the cancel and stops a run it missed.
            CancelPhase::Pull => {
                let _ = result.child::<(), IoError>()?;
                self.stop_local()
            }
            CancelPhase::Local => {
                result.child::<(), IoError>()??;
                Ok(Next::Done(self.accepted))
            }
        }
    }
}

/// Whether a holder may cancel a task family for its install's removal: the install's entry is
/// settled as `Removing` with the family's account, or settled as the deletion. A delayed
/// config, a conflict, another account or any other state proves nothing.
pub fn removal_confirmed(entry: &InstallEntry, account: UserId) -> bool {
    match entry {
        InstallEntry::Settled(None) => true,
        InstallEntry::Settled(Some(install)) => {
            install.state == InstallState::Removing && install.account == account
        }
        InstallEntry::Absent | InstallEntry::Conflict { .. } => false,
    }
}

/// The family a projection row is kept under: its first 64 key bytes.
fn family_at(key: &[u8]) -> Option<JobFamilyId> {
    let submission_id = SubmissionId(key.get(..32)?.try_into().ok()?);
    let request_digest = key.get(32..64)?.try_into().ok()?;
    Some(JobFamilyId {
        submission_id,
        request_digest,
    })
}

#[derive(Debug, PartialEq)]
enum OrphanPhase {
    Page,
    Spec,
    Entry(Box<LogicalJobSpec>),
    Publish,
    Account(Box<LogicalJobSpec>),
    Cancel,
}

/// Cancels the unfinished families this node holds whose install was removed or whose creator's
/// account was switched off, so a queued orphan no longer counts against the group quota.
/// Answers how many it cancelled.
#[derive(Debug, PartialEq)]
pub struct CancelOrphans {
    config: Arc<RealmConfigDocument>,
    local: NodeId,
    families: VecDeque<JobFamilyId>,
    after: Option<Key>,
    more: bool,
    cancelled: usize,
    now_ms: u64,
    phase: OrphanPhase,
}

type OrphanNext = Result<Next<usize>, StoreError>;

impl CancelOrphans {
    pub fn new(config: Arc<RealmConfigDocument>, local: NodeId) -> Self {
        Self {
            config,
            local,
            families: VecDeque::new(),
            after: None,
            more: true,
            cancelled: 0,
            now_ms: 0,
            phase: OrphanPhase::Page,
        }
    }

    fn page(&mut self) -> OrphanNext {
        if !self.more {
            return Ok(Next::Done(self.cancelled));
        }
        self.phase = OrphanPhase::Page;
        Ok(Next::Call(IoCall::Page {
            space: FAMILY_PROJECTION_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: self.after.clone(),
            limit: ORPHAN_PAGE,
        }))
    }

    /// Reads the spec of the next open family this node holds.
    fn next_family(&mut self) -> OrphanNext {
        let Some(family) = self.families.pop_front() else {
            return self.page();
        };
        self.phase = OrphanPhase::Spec;
        Ok(Next::Call(IoCall::Page {
            space: FAMILY_RECORD_KEYSPACE,
            prefix: kind_prefix(&family, JobRecordKind::Spec),
            after: None,
            limit: ORPHAN_PAGE,
        }))
    }

    /// Keeps the open families of a projection page that this node holds.
    fn judge(&mut self, rows: Vec<(Key, Value)>, next: Option<Key>) {
        (self.after, self.more) = (next.clone(), next.is_some());
        let realm_id = self.config.realm_id;
        for (key, value) in rows {
            let open = (ProjectionCache::decode(value.as_ref()))
                .and_then(|cache| cache.projection)
                .is_some_and(|projection| {
                    let running = matches!(
                        projection.state,
                        LogicalJobState::Queued
                            | LogicalJobState::Running
                            | LogicalJobState::Indeterminate
                    );
                    running && !projection.cancel_requested
                });
            let Some(family) = family_at(key.as_ref()).filter(|_| open) else {
                continue;
            };
            let view = FamilyView::resolve(&self.config, realm_id, family);
            if view.is_some_and(|view| view.holds(self.local)) {
                self.families.push_back(family);
            }
        }
    }
}

impl Operation for CancelOrphans {
    type Output = usize;
    type Error = StoreError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> OrphanNext {
        self.page()
    }

    fn next(&mut self, result: IoResult) -> OrphanNext {
        match std::mem::replace(&mut self.phase, OrphanPhase::Page) {
            OrphanPhase::Page => {
                let IoResult::Page { rows, next } = result else {
                    return Err(unexpected(result));
                };
                self.judge(rows, next);
                self.next_family()
            }
            OrphanPhase::Spec => {
                let IoResult::Page { rows, .. } = result else {
                    return Err(unexpected(result));
                };
                let spec = rows.iter().find_map(|(_, value)| {
                    let envelope = from_bytes::<JobRecordEnvelope>(value.as_ref()).ok()?;
                    match envelope.record {
                        JobFamilyRecord::Spec(spec) => Some(spec),
                        _ => None,
                    }
                });
                let Some(spec) = spec else {
                    return self.next_family();
                };
                let task = match tagged(&spec.payload) {
                    Some(Ok(task)) => task,
                    Some(Err(_)) => return self.next_family(),
                    None => {
                        let read = read_user_call(spec.created_by);
                        self.phase = OrphanPhase::Account(spec);
                        return Ok(Next::Call(read));
                    }
                };
                let read = ReadEntry::new(self.config.realm_id, task.install_id);
                self.phase = OrphanPhase::Entry(spec);
                Ok(Next::Call(IoCall::child(read)))
            }
            OrphanPhase::Entry(spec) => {
                let entry = result.child::<InstallEntry, RecordError>()?;
                let entry = entry.map_err(|error| StoreError::Message(error.to_string()))?;
                if !removal_confirmed(&entry, spec.created_by) {
                    return self.next_family();
                }
                let auth = account_auth(spec.created_by);
                let serving = Some((self.local, self.config.realm_id));
                let authority = CancelAuthority::InstallRemoved;
                let publish =
                    PublishCancelOperation::new(*spec, &auth, authority, serving, self.now_ms);
                self.phase = OrphanPhase::Publish;
                Ok(Next::Call(IoCall::child(publish)))
            }
            OrphanPhase::Publish => {
                match result.child::<(), JobRouteError>()? {
                    Ok(()) => self.cancelled += 1,
                    Err(error) => warn!(%error, "A removed install's task family kept running"),
                }
                self.next_family()
            }
            OrphanPhase::Account(spec) => {
                // A row that does not decode proves nothing; the next pass reads it again.
                let user = match read_user_result(result) {
                    Err(IoError::Codec(_)) => None,
                    user => user?,
                };
                // A person who is active again may have started it before this node heard of that.
                let settled = spec.created_at_ms.saturating_add(CLOCK_MARGIN_MS) <= self.now_ms;
                if !(settled && user.is_some_and(|user| user.stops_work())) {
                    return self.next_family();
                }
                let auth = account_auth(spec.created_by);
                let token = Some(AuthToken::internal(auth.clone()));
                let serving = Some((self.local, self.config.realm_id));
                let cancel =
                    CancelFamilyOperation::new(&auth, spec.job_id, token, serving, self.now_ms);
                self.phase = OrphanPhase::Cancel;
                Ok(Next::Call(IoCall::child(cancel)))
            }
            OrphanPhase::Cancel => {
                match result.child::<Option<()>, JobRouteError>()? {
                    Ok(cancelled) => self.cancelled += usize::from(cancelled.is_some()),
                    Err(error) => warn!(%error, "A switched-off account's job kept running"),
                }
                self.next_family()
            }
        }
    }
}

#[cfg(test)]
#[path = "cancel_tests.rs"]
mod tests;
