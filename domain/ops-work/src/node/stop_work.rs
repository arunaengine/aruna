//! Stops the work of switched-off accounts on this node: the job families it holds, then the jobs
//! that run or wait here.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    JOB_KEYSPACE, KEY_WAIT_KEYSPACE, SCHEDULE_INDEX_KEYSPACE, USER_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::family::CLOCK_MARGIN_MS;
use aruna_core::structs::execution::job::identity::{
    DUE_INDEX_PREFIX, EXTERNAL_DUE_PREFIX, JobId, LEASE_INDEX_PREFIX,
};
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::key_wait::{JOB_WAITS, waiting_job};
use aruna_core::structs::execution::job::local::{JobRecord, job_record_key, parse_schedule_key};
use aruna_core::structs::execution::workflow_run::WorkflowRunRecord;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::identity::user::User;
use aruna_core::types::{Key, KeySpace, Value};
use tracing::{info, warn};

use crate::jobs::lifecycle::cancel::FlagRunOperation;
use crate::jobs::submit::schedule_drain_effect;
use crate::plugins::rows::StoreError;
use crate::plugins::task::cancel::CancelOrphans;
use crate::workflows::CatalogError;
use crate::workflows::runs::cancel::CancelRunOperation;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};

/// Schedule rows one page of the pass reads.
const SCHEDULE_PAGE: usize = 256;

/// One pass over the unfinished work on this node that cancels what a switched-off account
/// started. Each node reads its own copy of the accounts, so none waits for another one.
#[derive(Debug, PartialEq)]
pub struct StopWorkOperation {
    local: NodeId,
    realm_id: RealmId,
    now_ms: u64,
    /// The indexes still to read, the current one last. A job moves from those that wait for a
    /// key to the due ones and on to the running ones, so they are read in that order.
    indexes: Vec<(KeySpace, &'static [u8])>,
    after: Option<Key>,
    /// The jobs of the current page, then those of them to cancel.
    jobs: Vec<JobRecord>,
    step: StopStep,
}

#[derive(Debug, PartialEq)]
enum StopStep {
    Config,
    Families,
    Page,
    Records,
    Accounts,
    Run(JobId),
    Job(JobId),
}

type StopNext = Result<Next<()>, IoError>;

impl Operation for StopWorkOperation {
    type Output = ();
    type Error = IoError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> StopNext {
        let read = GetConfigOperation::new(self.realm_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> StopNext {
        match std::mem::replace(&mut self.step, StopStep::Page) {
            StopStep::Config => match result.child::<RealmConfigDocument, GetConfigError>()? {
                Ok(config) => {
                    self.step = StopStep::Families;
                    let cancel = CancelOrphans::new(Arc::new(config), self.local);
                    Ok(Next::Call(IoCall::child(cancel)))
                }
                Err(error) => {
                    warn!(%error, "Families of switched-off accounts wait for the realm config");
                    self.page()
                }
            },
            StopStep::Families => {
                if let Err(error) = result.child::<usize, StoreError>()? {
                    warn!(%error, "Families of switched-off accounts were not all cancelled");
                }
                self.page()
            }
            StopStep::Page => {
                let (rows, next) = result.page()?;
                self.after = next;
                if self.after.is_none() {
                    self.indexes.pop();
                }
                let job_of = |key: &Key| {
                    let scheduled = parse_schedule_key(key).ok().map(|(_, job_id)| job_id);
                    scheduled.or_else(|| waiting_job(key))
                };
                let reads = (rows.iter())
                    .filter_map(|(key, _)| job_of(key))
                    .map(|job_id| (JOB_KEYSPACE, job_record_key(job_id)));
                self.step = StopStep::Records;
                Ok(Next::Call(IoCall::Read(reads.collect())))
            }
            StopStep::Records => {
                self.jobs = (result.values()?.iter().flatten())
                    .filter_map(|row| JobRecord::from_bytes(row).ok())
                    .filter(started_work)
                    // A person who is active again may have started it before this node knew.
                    .filter(|job| job.created_at_ms.saturating_add(CLOCK_MARGIN_MS) <= self.now_ms)
                    .collect();
                let creators = self
                    .jobs
                    .iter()
                    .map(|job| job.created_by.to_bytes().to_vec());
                let reads = creators.map(|key| (USER_KEYSPACE, Key::from(key)));
                self.step = StopStep::Accounts;
                Ok(Next::Call(IoCall::Read(reads.collect())))
            }
            StopStep::Accounts => {
                let users = result.values()?;
                let mut off = users.into_iter().map(stops_work);
                self.jobs.retain(|_| off.next().unwrap_or(false));
                self.next_job()
            }
            StopStep::Run(job_id) => {
                if let Err(error) = result.child::<WorkflowRunRecord, CatalogError>()? {
                    warn!(%job_id, %error, "A switched-off account's run was not cancelled");
                }
                self.next_job()
            }
            StopStep::Job(job_id) => {
                if let Err(error) = result.child::<bool, IoError>()? {
                    warn!(%job_id, %error, "A switched-off account's job was not cancelled");
                }
                self.next_job()
            }
        }
    }
}

impl StopWorkOperation {
    pub fn new(local: NodeId, realm_id: RealmId) -> Self {
        Self {
            local,
            realm_id,
            now_ms: 0,
            indexes: vec![
                (SCHEDULE_INDEX_KEYSPACE, LEASE_INDEX_PREFIX),
                (SCHEDULE_INDEX_KEYSPACE, DUE_INDEX_PREFIX),
                (SCHEDULE_INDEX_KEYSPACE, EXTERNAL_DUE_PREFIX),
                (KEY_WAIT_KEYSPACE, JOB_WAITS),
            ],
            after: None,
            jobs: Vec::new(),
            step: StopStep::Config,
        }
    }

    fn page(&mut self) -> StopNext {
        let Some((space, prefix)) = self.indexes.last() else {
            // The drain settles what the cancelled jobs left behind.
            return Ok(Next::Then {
                output: (),
                calls: vec![IoCall::Effect(Box::new(schedule_drain_effect()))],
            });
        };
        self.step = StopStep::Page;
        Ok(Next::Call(IoCall::Page {
            space,
            prefix: Key::from(prefix.to_vec()),
            after: self.after.take(),
            limit: SCHEDULE_PAGE,
        }))
    }

    /// Cancels the next job, a workflow run with all its steps.
    fn next_job(&mut self) -> StopNext {
        let Some(job) = self.jobs.pop() else {
            return self.page();
        };
        let job_id = job.job_id;
        info!(%job_id, kind = job.payload.kind(), "Cancelling work of a switched-off account");
        if let Some(run) = CancelRunOperation::switched_off(&job) {
            self.step = StopStep::Run(job_id);
            return Ok(Next::Call(IoCall::child(run)));
        }
        self.step = StopStep::Job(job_id);
        let serving = Some((self.local, self.realm_id));
        let flag = FlagRunOperation::new(job_id, serving, self.now_ms);
        Ok(Next::Call(IoCall::child(flag)))
    }
}

/// Whether a job is work of its creator that no cancel reached yet. Follow-ups of finished work
/// go on, and so does a persistent id, for which others may wait as well.
fn started_work(job: &JobRecord) -> bool {
    let follows = matches!(
        job.payload,
        JobPayload::MintPersistentId(_)
            | JobPayload::WebhookDelivery(_)
            | JobPayload::EmailDelivery(_)
    );
    !(job.cancel_requested || job.payload.is_internal() || follows)
}

/// An account this node does not have, or cannot decode, stops nothing.
fn stops_work(user: Option<Value>) -> bool {
    user.and_then(|row| User::from_bytes(&row).ok())
        .is_some_and(|user| user.stops_work())
}

#[cfg(test)]
#[path = "stop_work_tests.rs"]
mod tests;
