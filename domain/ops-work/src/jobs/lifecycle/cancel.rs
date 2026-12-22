//! Cancels one request family by signing a cancel record and asking executions to stop.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, JobRecordFrame, NetEffect};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, ExecutionSignEvent, NetEvent};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::jobs::{JobEffect, JobEvent, JobRequest, JobResponse};
use aruna_core::keyspaces::JOB_KEYSPACE;
use aruna_core::metadata::AuthToken;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::job::family::{
    CancelAuthority, ExecutionClaim, ExpiryReason, JobCancelRecord, JobFamilyId, JobFamilyRecord,
    JobProjection, JobRecordEnvelope, JobRecordKind, LogicalJobSpec,
};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::tagged;
use aruna_core::structs::execution::job::local::job_record_key;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::task::TaskEvent;
use tracing::{debug, warn};

use super::LifecycleError;
use super::admit::forwarded::GroupWriteOperation;
use super::alias::AliasFamilyOperation;
use super::family_reads::{FamilyProjectionOperation, FamilyView};
use super::outbox::schedule_outbox_drain;
use super::routing::decidable;
use super::updates::{PublishTerminalOperation, SETTLE_RETRY_AFTER, schedule_terminal_settle};
use crate::jobs::records::RecordStoreError;
use crate::jobs::records::admit::Admission;
use crate::jobs::records::append::{
    AppendOutcome, AppendRecordConfig, AppendRecordOperation, RecordOrigin,
};
use crate::jobs::records::family::{FamilyReadError, LoadFamilyOperation};
use crate::jobs::records::pages::ServingNode;
use crate::jobs::records::verify::FamilyView as HolderView;
use crate::jobs::route::{JobRouteError, JobRouteOperation, JobRouteOutcome};
use crate::jobs::store::job_calls::{CancelRequestOutcome, set_cancel_requested};
use crate::jobs::store::mutation_error::JobMutationError;
use crate::jobs::submit::schedule_drain_effect;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};

/// Cancels one external job through its family; `None` means the alias names no family here, so
/// the caller keeps its ordinary local cancellation. Every known active execution is asked to
/// stop; a partitioned one may still finish and stays visible as a late completion.
#[derive(Debug, PartialEq)]
pub struct CancelFamilyOperation {
    auth: AuthContext,
    job_id: JobId,
    token: Option<AuthToken>,
    serving: ServingNode,
    /// The node that asked; `None` for a caller on this node.
    peer: Option<NodeId>,
    now_ms: u64,
    step: CancelStep,
    /// Why this node's runs were not stopped; answered once the remote stops were asked.
    local_failure: Option<IoError>,
}

#[derive(Debug, PartialEq)]
enum CancelStep {
    Alias,
    Projection(JobFamilyId),
    Authority(Box<CancelTarget>),
    Publish(Box<CancelTarget>),
    Local(Box<JobProjection>),
    Stop(Vec<NodeId>),
}

/// What a cancel of one family found.
#[derive(Debug, PartialEq)]
struct CancelTarget {
    family: JobFamilyId,
    projection: JobProjection,
    spec: LogicalJobSpec,
}

type CancelNext = Result<Next<Option<()>>, JobRouteError>;

impl Operation for CancelFamilyOperation {
    type Output = Option<()>;
    type Error = JobRouteError;

    fn first(&mut self) -> CancelNext {
        Ok(Next::Call(IoCall::child(AliasFamilyOperation::new(
            self.job_id,
        ))))
    }

    fn next(&mut self, result: IoResult) -> CancelNext {
        match std::mem::replace(&mut self.step, CancelStep::Alias) {
            CancelStep::Alias => {
                let Some(family) = result.child::<Option<JobFamilyId>, JobRouteError>()?? else {
                    return Ok(Next::Done(None));
                };
                self.step = CancelStep::Projection(family);
                let read = FamilyProjectionOperation::new(self.job_id, self.now_ms);
                let read = read.for_reader(self.auth.user_id);
                Ok(Next::Call(IoCall::child(read)))
            }
            CancelStep::Projection(family) => {
                let read = result.child::<Option<FamilyView>, JobRouteError>()??;
                self.projected(family, read)
            }
            CancelStep::Authority(target) => match result.child::<bool, IoError>()? {
                Ok(true) => self.publish(target, CancelAuthority::GroupAdmin),
                Ok(false) | Err(_) => Err(JobRouteError::Forbidden),
            },
            CancelStep::Publish(target) => {
                result.child::<(), JobRouteError>()??;
                self.stop_local(target)
            }
            CancelStep::Local(projection) => {
                if let Err(error) = result.child::<(), IoError>()? {
                    self.local_failure = Some(error);
                }
                let mut executors: Vec<NodeId> = projection
                    .executions
                    .iter()
                    .filter(|execution| !execution.state.is_terminal())
                    .map(|execution| execution.executor_node_id)
                    .collect();
                executors.reverse();
                self.stop_next(executors)
            }
            CancelStep::Stop(executors) => {
                if let Err(error) = result.child::<JobRouteOutcome, JobRouteError>()? {
                    warn!(error = %error, "Cancel delivery to an executor failed");
                }
                self.stop_next(executors)
            }
        }
    }
}

impl CancelFamilyOperation {
    pub fn new(
        auth: &AuthContext,
        job_id: JobId,
        token: Option<AuthToken>,
        serving: ServingNode,
        now_ms: u64,
    ) -> Self {
        Self {
            auth: auth.clone(),
            job_id,
            token,
            serving,
            peer: None,
            now_ms,
            step: CancelStep::Alias,
            local_failure: None,
        }
    }

    /// A cancel another node asked for.
    pub fn from_peer(mut self, peer: Option<NodeId>) -> Self {
        self.peer = peer;
        self
    }

    fn projected(&mut self, family: JobFamilyId, read: Option<FamilyView>) -> CancelNext {
        let Some((projected, spec)) = read else {
            return Ok(Next::Done(None));
        };
        // Cancel authority is a decision: a truncated projection proves nothing.
        decidable(&projected)?;
        let projection = projected
            .projection
            .ok_or_else(|| unavailable("job family has no projection"))?;
        let target = Box::new(CancelTarget {
            family,
            projection,
            spec,
        });
        // The submitter is checked by every holder again; a group admin's permission is
        // checked here and the signature is that statement.
        let (local, _) = self.serving.ok_or(JobRouteError::Forbidden)?;
        if self.auth.user_id == target.spec.created_by {
            // A plugin task's account speaks only through its receiver, never as a group writer.
            return match submitter_from(&target.spec, self.peer.unwrap_or(local)) {
                true => self.publish(target, CancelAuthority::Submitter),
                false => Err(JobRouteError::Forbidden),
            };
        }
        let check = GroupWriteOperation::new(&self.auth, target.spec.group_id, local);
        self.step = CancelStep::Authority(target);
        Ok(Next::Call(IoCall::child(check)))
    }

    fn publish(&mut self, target: Box<CancelTarget>, authority: CancelAuthority) -> CancelNext {
        // A repeat reuses the cancel the family admitted, so only the stops run again.
        if target.projection.cancel_requested {
            return self.stop_local(target);
        }
        let publish = PublishCancelOperation::new(
            target.spec.clone(),
            &self.auth,
            authority,
            self.serving,
            self.now_ms,
        );
        self.step = CancelStep::Publish(target);
        Ok(Next::Call(IoCall::child(publish)))
    }

    fn stop_local(&mut self, target: Box<CancelTarget>) -> CancelNext {
        let local = CancelRunsOperation::new(target.family, self.serving, self.now_ms);
        self.step = CancelStep::Local(Box::new(target.projection));
        Ok(Next::Call(IoCall::child(local)))
    }

    fn stop_next(&mut self, mut executors: Vec<NodeId>) -> CancelNext {
        let (Some(token), Some((local, realm_id))) = (self.token.clone(), self.serving) else {
            return self.finish();
        };
        // A local execution has no network cancel: the local runs were flagged already.
        let Some(executor) = executors.pop().filter(|executor| *executor != local) else {
            return match executors.is_empty() {
                true => self.finish(),
                false => self.stop_next(executors),
            };
        };
        let request = JobRequest::Cancel {
            auth_token: token,
            job_id: self.job_id,
        };
        let route = JobRouteOperation::new(realm_id, local, self.job_id, Some(request))
            .with_responder(Some(executor));
        self.step = CancelStep::Stop(executors);
        Ok(Next::Call(IoCall::child(route)))
    }

    /// The cancel is recorded. Runs this node could not stop answer unavailable, so the caller
    /// repeats the cancel and only the stops run again.
    fn finish(&mut self) -> CancelNext {
        match self.local_failure.take() {
            Some(error) => Err(unavailable(format!("local runs not stopped: {error}"))),
            None => Ok(Next::Done(Some(()))),
        }
    }
}

/// Records that the submitter deleted a finished run, so every holder answers it as absent. A
/// job without a family here records nothing.
#[derive(Debug, PartialEq)]
pub struct PublishDeletionOperation {
    auth: AuthContext,
    job_id: JobId,
    serving: ServingNode,
    now_ms: u64,
    publishing: bool,
}

impl Operation for PublishDeletionOperation {
    type Output = ();
    type Error = JobRouteError;

    fn first(&mut self) -> PublishNext {
        let read = FamilyProjectionOperation::new(self.job_id, self.now_ms);
        let read = read.for_reader(self.auth.user_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> PublishNext {
        if self.publishing {
            result.child::<(), JobRouteError>()??;
            return Ok(Next::Done(()));
        }
        let Some((_, spec)) = result.child::<Option<FamilyView>, JobRouteError>()?? else {
            return Ok(Next::Done(()));
        };
        if spec.created_by != self.auth.user_id {
            return Err(JobRouteError::NotFound);
        }
        self.publishing = true;
        let publish = PublishCancelOperation::new(
            spec,
            &self.auth,
            CancelAuthority::Deletion,
            self.serving,
            self.now_ms,
        );
        Ok(Next::Call(IoCall::child(publish)))
    }
}

impl PublishDeletionOperation {
    pub fn new(auth: &AuthContext, job_id: JobId, serving: ServingNode, now_ms: u64) -> Self {
        Self {
            auth: auth.clone(),
            job_id,
            serving,
            now_ms,
            publishing: false,
        }
    }
}

/// Signs and appends the cancellation. Only a current family holder may author it; another node
/// forwards a cancel to the holders, and a deletion needs a holder here.
#[derive(Debug, PartialEq)]
pub struct PublishCancelOperation {
    spec: LogicalJobSpec,
    auth: AuthContext,
    authority: CancelAuthority,
    serving: ServingNode,
    ids: IdMint,
    now_ms: u64,
    /// Whether this node still hands the family over, so a new holder may not know it yet.
    departed: bool,
    step: PublishStep,
}

#[derive(Debug, PartialEq)]
enum PublishStep {
    Config,
    Forward(Vec<NodeId>),
    Sign,
    Append,
}

type PublishNext = Result<Next<()>, JobRouteError>;

impl Operation for PublishCancelOperation {
    type Output = ();
    type Error = JobRouteError;

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> PublishNext {
        let (_, realm_id) = self.node()?;
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(realm_id))))
    }

    fn next(&mut self, result: IoResult) -> PublishNext {
        match std::mem::replace(&mut self.step, PublishStep::Append) {
            PublishStep::Config => {
                let config = result.child::<RealmConfigDocument, GetConfigError>()?;
                let config = config.map_err(|_| unavailable("realm config unavailable"))?;
                self.configured(&config)
            }
            PublishStep::Forward(holders) => {
                let answer = result.child::<JobRouteOutcome, JobRouteError>()?;
                self.forwarded(holders, answer)
            }
            PublishStep::Sign => self.signed(result),
            PublishStep::Append => {
                let outcome = result.child::<AppendOutcome, RecordStoreError>()?;
                let outcome = outcome.map_err(unavailable)?;
                if !matches!(
                    outcome.admission,
                    Admission::Authentic | Admission::Duplicate
                ) {
                    return Err(unavailable(
                        "job cancellation is awaiting authentic admission",
                    ));
                }
                debug!(job_id = %self.spec.job_id, "Job cancellation published");
                // A drained outbox has no timer, so the cancel wakes it to reach other holders.
                let wake = effect_call(schedule_outbox_drain(Duration::ZERO));
                Ok(Next::Then {
                    output: (),
                    calls: vec![wake],
                })
            }
        }
    }
}

impl PublishCancelOperation {
    pub fn new(
        spec: LogicalJobSpec,
        auth: &AuthContext,
        authority: CancelAuthority,
        serving: ServingNode,
        now_ms: u64,
    ) -> Self {
        Self {
            spec,
            auth: auth.clone(),
            authority,
            serving,
            ids: IdMint::default(),
            now_ms,
            departed: false,
            step: PublishStep::Config,
        }
    }

    /// Cancels a family without an outcome in the submitter's name. Only a holder does; another
    /// node publishes nothing.
    pub fn expiry(
        spec: LogicalJobSpec,
        reason: ExpiryReason,
        serving: ServingNode,
        now_ms: u64,
    ) -> Self {
        let auth = AuthContext::new(spec.created_by, spec.realm_id);
        let authority = CancelAuthority::Expiry(reason);
        Self::new(spec, &auth, authority, serving, now_ms)
    }

    fn node(
        &self,
    ) -> Result<(NodeId, aruna_core::structs::identity::realm::RealmId), JobRouteError> {
        self.serving
            .ok_or_else(|| unavailable("network handle unavailable"))
    }

    fn configured(&mut self, config: &RealmConfigDocument) -> PublishNext {
        let (local, realm_id) = self.node()?;
        let family = JobFamilyId {
            submission_id: self.spec.submission_id,
            request_digest: self.spec.request_digest,
        };
        let view = HolderView::resolve(config, realm_id, family)
            .ok_or_else(|| unavailable("job family holder view unavailable"))?;
        if view.holds(local) {
            return self.sign();
        }
        if matches!(self.authority, CancelAuthority::Expiry(_)) {
            return Ok(Next::Done(()));
        }
        // A forwarded cancel names no deletion, so only a holder records one.
        if self.authority == CancelAuthority::Deletion {
            return Err(unavailable("this node does not hold the job family"));
        }
        self.departed = view.departed(local);
        let mut holders: Vec<NodeId> = view
            .holders()
            .iter()
            .copied()
            .filter(|holder| view.holds(*holder))
            .collect();
        holders.reverse();
        self.forward_next(holders)
    }

    fn forward_next(&mut self, mut holders: Vec<NodeId>) -> PublishNext {
        let Some(holder) = holders.pop() else {
            return Err(unavailable("job family has no reachable holder"));
        };
        let (local, realm_id) = self.node()?;
        let request = JobRequest::Cancel {
            auth_token: AuthToken::internal(self.auth.clone()),
            job_id: self.spec.job_id,
        };
        let route = JobRouteOperation::new(realm_id, local, self.spec.job_id, Some(request))
            .with_responder(Some(holder));
        self.step = PublishStep::Forward(holders);
        Ok(Next::Call(IoCall::child(route)))
    }

    fn forwarded(
        &mut self,
        holders: Vec<NodeId>,
        answer: Result<JobRouteOutcome, JobRouteError>,
    ) -> PublishNext {
        let response = match answer {
            Ok(JobRouteOutcome::Remote(response)) => response,
            Ok(JobRouteOutcome::Local) => return self.forward_next(holders),
            Err(error) => {
                debug!(error = %error, "Family cancellation forwarding failed");
                return self.forward_next(holders);
            }
        };
        match response {
            JobResponse::Cancelled { .. } => Ok(Next::Done(())),
            JobResponse::Unauthorized => Err(JobRouteError::Unauthorized),
            JobResponse::Forbidden => Err(JobRouteError::Forbidden),
            JobResponse::NotFound if self.departed => self.forward_next(holders),
            JobResponse::NotFound => Err(JobRouteError::NotFound),
            JobResponse::Unavailable(error) => {
                debug!(error, "Family cancellation holder unavailable");
                self.forward_next(holders)
            }
            response => Err(unavailable(format!(
                "unexpected family cancel response: {response:?}"
            ))),
        }
    }

    fn sign(&mut self) -> PublishNext {
        let (publisher, realm_id) = self.node()?;
        let spec = &self.spec;
        let record = JobCancelRecord {
            cancel_id: self.ids.mint(self.now_ms),
            submission_id: spec.submission_id,
            request_digest: spec.request_digest,
            job_id: spec.job_id,
            spec_digest: spec.spec_digest,
            requested_by: self.auth.user_id,
            authority: self.authority,
            requested_at_ms: self.now_ms,
        };
        let claim = ExecutionClaim {
            realm_id,
            record: JobFamilyRecord::Cancel(record),
            publisher,
        };
        self.step = PublishStep::Sign;
        let effect = Effect::Net(NetEffect::ExecutionSign(Box::new(claim)));
        Ok(Next::Call(effect_call(effect)))
    }

    fn signed(&mut self, result: IoResult) -> PublishNext {
        let expected = "Event::Net(NetEvent::ExecutionSign)";
        let IoResult::Event(event) = result else {
            let got = result.label();
            return Err(IoError::Unexpected { expected, got }.into());
        };
        let envelope = match *event {
            Event::Net(NetEvent::ExecutionSign(ExecutionSignEvent::Signed(envelope))) => *envelope,
            Event::Net(NetEvent::ExecutionSign(ExecutionSignEvent::Unavailable(error))) => {
                return Err(internal(error));
            }
            _ => {
                let got = "another event";
                return Err(IoError::Unexpected { expected, got }.into());
            }
        };
        let (local_node_id, realm_id) = self.node()?;
        let record = JobRecordFrame::new(envelope).map_err(internal)?;
        self.step = PublishStep::Append;
        let append = AppendRecordOperation::new(AppendRecordConfig {
            realm_id,
            local_node_id,
            record,
            local: None,
            origin: RecordOrigin::Local,
            now_ms: self.now_ms,
        });
        Ok(Next::Call(IoCall::child(append)))
    }
}

/// Stops every physical execution of one family this node runs and signed no stop record for.
/// The replicated record reaches no local attempt, so each row is flagged here and the drain is
/// woken once. A row that fails does not stop the others; the first failure is passed on.
#[derive(Debug, PartialEq)]
pub struct CancelRunsOperation {
    family: JobFamilyId,
    serving: ServingNode,
    now_ms: u64,
    /// The receipts, kept while the stop records are read.
    receipts: Option<Vec<JobRecordEnvelope>>,
    /// Rows still to flag, the next one last; `None` until the records are read.
    pending: Option<Vec<JobId>>,
    flagged: bool,
    /// The first row that could not be flagged.
    failed: Option<IoError>,
    /// The failure held back while the drain wakes for the rows flagged before it.
    waking: Option<IoError>,
}

type LocalRunsNext = Result<Next<()>, IoError>;

impl Operation for CancelRunsOperation {
    type Output = ();
    type Error = IoError;

    fn first(&mut self) -> LocalRunsNext {
        if self.serving.is_none() {
            return Ok(Next::Done(()));
        }
        let read = LoadFamilyOperation::kind(self.family, JobRecordKind::Receipt);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> LocalRunsNext {
        if let Some(error) = self.waking.take() {
            return match result.task()? {
                TaskEvent::TimerScheduled { .. } | TaskEvent::Error { .. } => Err(error),
                _ => Err(IoError::Unexpected {
                    expected: "TaskEvent::TimerScheduled",
                    got: "another task event",
                }),
            };
        }
        if self.pending.is_some() {
            match result.child::<bool, IoError>()? {
                Ok(flagged) => self.flagged |= flagged,
                Err(error) => {
                    self.failed.get_or_insert(error);
                }
            }
            return self.flag_next();
        }
        let records = match result.child::<Vec<JobRecordEnvelope>, FamilyReadError>()? {
            Ok(records) => records,
            Err(error) => {
                warn!(error = %error, "Family records unreadable for a local cancel");
                return Err(IoError::Storage(StorageError::ReadError(error.to_string())));
            }
        };
        let Some(receipts) = self.receipts.take() else {
            self.receipts = Some(records);
            let stops = LoadFamilyOperation::kind(self.family, JobRecordKind::Stop);
            return Ok(Next::Call(IoCall::child(stops)));
        };
        let Some((local, _)) = self.serving else {
            return Ok(Next::Done(()));
        };
        let mut pending = local_physical_jobs(&receipts, &records, local);
        pending.reverse();
        self.pending = Some(pending);
        self.flag_next()
    }
}

impl CancelRunsOperation {
    pub fn new(family: JobFamilyId, serving: ServingNode, now_ms: u64) -> Self {
        Self {
            family,
            serving,
            now_ms,
            receipts: None,
            pending: None,
            flagged: false,
            failed: None,
            waking: None,
        }
    }

    fn flag_next(&mut self) -> LocalRunsNext {
        if let Some(physical) = self.pending.as_mut().and_then(Vec::pop) {
            let flag = FlagRunOperation::new(physical, self.serving, self.now_ms);
            return Ok(Next::Call(IoCall::child(flag)));
        }
        let wake = effect_call(schedule_drain_effect());
        match (self.failed.take(), self.flagged) {
            (None, true) => Ok(Next::Then {
                output: (),
                calls: vec![wake],
            }),
            (None, false) => Ok(Next::Done(())),
            // The rows flagged before the failure still need the drain to stop them.
            (Some(error), true) => {
                self.waking = Some(error);
                Ok(Next::Call(wake))
            }
            (Some(error), false) => Err(error),
        }
    }
}

/// Requests cancellation of one local physical row and answers whether the drain must look at
/// it. A settled or pruned row is a no-op. A failed write or a row that does not decode signals
/// the row's running attempt, then fails. The settle timer retries a pending publication.
#[derive(Debug, PartialEq)]
pub struct FlagRunOperation {
    physical: JobId,
    serving: ServingNode,
    now_ms: u64,
    step: FlagStep,
}

#[derive(Debug, PartialEq)]
enum FlagStep {
    Request,
    /// The stored row of a request that found none.
    Row,
    Publish,
    Timer,
    /// The runtime signal of a row whose flag was lost, then that failure.
    Signal(IoError),
}

impl Operation for FlagRunOperation {
    type Output = bool;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<bool>, IoError> {
        let request = set_cancel_requested(self.physical, self.now_ms);
        Ok(Next::Call(IoCall::child(request)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        let physical = self.physical;
        match std::mem::replace(&mut self.step, FlagStep::Request) {
            FlagStep::Request => match result.child::<CancelRequestOutcome, JobMutationError>()? {
                Ok(CancelRequestOutcome::Cancelled(record)) => {
                    self.step = FlagStep::Publish;
                    let publish = PublishTerminalOperation::new(record, self.serving, self.now_ms);
                    Ok(Next::Call(IoCall::child(publish)))
                }
                Ok(CancelRequestOutcome::Flagged(_)) => {
                    debug!(job_id = %physical, "Local execution cancelled by its family");
                    Ok(Next::Done(true))
                }
                Ok(CancelRequestOutcome::AlreadyTerminal(_)) => Ok(Next::Done(false)),
                // A row that does not decode reads as missing, so its stored bytes decide.
                Err(JobMutationError::NotFound) => {
                    self.step = FlagStep::Row;
                    let row = (JOB_KEYSPACE, job_record_key(physical));
                    Ok(Next::Call(IoCall::Read(vec![row])))
                }
                Err(error) => {
                    warn!(job_id = %physical, error = %error, "Local execution cancel flag failed");
                    self.signal(IoError::Storage(StorageError::WriteError(
                        error.to_string(),
                    )))
                }
            },
            FlagStep::Row => {
                if result.value()?.is_none() {
                    return Ok(Next::Done(false));
                }
                warn!(job_id = %physical, "Local execution row unreadable for a cancel");
                let error = StorageError::ReadError("job row does not decode".to_string());
                self.signal(IoError::Storage(error))
            }
            FlagStep::Publish => {
                let published = match result.child::<bool, LifecycleError>()? {
                    Ok(published) => published,
                    Err(error) => {
                        warn!(error = %error, "Execution publication failed");
                        false
                    }
                };
                if published {
                    return Ok(Next::Done(true));
                }
                self.step = FlagStep::Timer;
                let timer = schedule_terminal_settle(SETTLE_RETRY_AFTER);
                Ok(Next::Call(effect_call(timer)))
            }
            FlagStep::Timer => match result.task()? {
                TaskEvent::TimerScheduled { .. } | TaskEvent::Error { .. } => Ok(Next::Done(true)),
                _ => Err(IoError::Unexpected {
                    expected: "TaskEvent::TimerScheduled",
                    got: "another task event",
                }),
            },
            FlagStep::Signal(error) => match result.event()? {
                Event::Job(JobEvent::CancelRequested { .. }) => Err(error),
                _ => Err(IoError::Unexpected {
                    expected: "JobEvent::CancelRequested",
                    got: "another event",
                }),
            },
        }
    }
}

impl FlagRunOperation {
    pub fn new(physical: JobId, serving: ServingNode, now_ms: u64) -> Self {
        Self {
            physical,
            serving,
            now_ms,
            step: FlagStep::Request,
        }
    }

    /// No lease renewal sees a flag that was not written, so the running attempt is signalled.
    fn signal(&mut self, error: IoError) -> Result<Next<bool>, IoError> {
        self.step = FlagStep::Signal(error);
        let request = JobEffect::RequestCancel {
            job_id: self.physical,
        };
        Ok(Next::Call(effect_call(Effect::Job(request))))
    }
}

/// Whether `from` may speak for a spec's submitter. A plugin task's account has no credential
/// of its own, so only its receiver, the ingress that admission checked, speaks for it.
pub(crate) fn submitter_from(spec: &LogicalJobSpec, from: NodeId) -> bool {
    tagged(&spec.payload).is_none() || from == spec.ingress_node_id
}

/// Physical rows of the executions this node signed a receipt and no stop record for.
fn local_physical_jobs(
    receipts: &[JobRecordEnvelope],
    stops: &[JobRecordEnvelope],
    local: NodeId,
) -> Vec<JobId> {
    let stopped: Vec<_> = stops
        .iter()
        .filter_map(|envelope| match &envelope.record {
            JobFamilyRecord::Stop(stop) if stop.executor_node_id == local => {
                Some(stop.execution_id)
            }
            _ => None,
        })
        .collect();
    receipts
        .iter()
        .filter_map(|envelope| match &envelope.record {
            JobFamilyRecord::Receipt(receipt) if receipt.executor_node_id == local => {
                Some((receipt.execution_id, receipt.physical_job_id))
            }
            _ => None,
        })
        .filter(|(execution_id, _)| !stopped.contains(execution_id))
        .map(|(_, physical)| physical)
        .collect()
}

fn effect_call(effect: Effect) -> IoCall {
    IoCall::Effect(Box::new(effect))
}

fn internal(reason: impl std::fmt::Display) -> JobRouteError {
    JobRouteError::Internal(reason.to_string())
}

fn unavailable(reason: impl std::fmt::Display) -> JobRouteError {
    JobRouteError::Unavailable(reason.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jobs::records::project::ProjectedFamily;
    use crate::jobs::records::reduce::reduce_family;
    use crate::tests::records::{Family, REALM, node};
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::execution::job::family::{
        ExecutionRole, PhysicalExecutionState, ProjectedExecution,
    };
    use aruna_core::structs::execution::job::local::JobRecord;
    use aruna_core::task::TaskKey;
    use aruna_core::types::Value;
    use ulid::Ulid;

    fn child<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn job() -> JobId {
        JobId::from_bytes([3; 16])
    }

    fn serving() -> ServingNode {
        Some((node(1), REALM))
    }

    fn flag() -> FlagRunOperation {
        FlagRunOperation::new(job(), serving(), 5)
    }

    fn record(family: &Family) -> JobRecord {
        let spec = family.spec();
        JobRecord::new(
            job(),
            aruna_core::structs::execution::job::input::JobPayload::Execution(spec.payload),
            spec.created_by,
            node(1),
            1,
            1,
            None,
        )
    }

    // A settled row needs no drain; a flagged one does.
    #[test]
    fn flag_outcomes() {
        let family = Family::new([1; 32]);
        let answer = |outcome| {
            let mut operation = flag();
            operation.first().expect("the request starts");
            operation.next(child(outcome))
        };
        let done = CancelRequestOutcome::AlreadyTerminal(record(&family));
        assert_eq!(
            answer(Ok::<_, JobMutationError>(done)),
            Ok(Next::Done(false))
        );
        let flagged = CancelRequestOutcome::Flagged(record(&family));
        assert_eq!(
            answer(Ok::<_, JobMutationError>(flagged)),
            Ok(Next::Done(true))
        );
    }

    // A cancel write that lost every conflict retry signals the running attempt, then fails.
    #[test]
    fn flag_failure_passed() {
        let mut store = set_cancel_requested(job(), 5);
        let mut turn = store.first();
        let exhausted = loop {
            assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
            let lost = Err::<(JobRecord, bool), _>(JobMutationError::Conflict);
            match store.next(child(lost)) {
                Ok(Next::Call(IoCall::Delay(_))) => turn = store.next(IoResult::Woke),
                other => break other.expect_err("the retries run out"),
            }
        };
        let written = StorageError::WriteError(exhausted.to_string());
        let mut operation = flag();
        operation.first().expect("the request starts");
        let failed = Err::<CancelRequestOutcome, _>(exhausted);
        let signal = operation.next(child(failed));
        assert_eq!(signal, Ok(Next::Call(signal_call())));
        let failure = Err(IoError::Storage(written));
        assert_eq!(operation.next(signalled()), failure);
    }

    // A missing row needs no drain. A row that does not decode also reads as missing, so its
    // stored bytes fail the flag once its attempt was signalled.
    #[test]
    fn undecoded_row_fails() {
        let stored = |row: Option<Value>| {
            let mut operation = flag();
            operation.first().expect("the request starts");
            let missing = Err::<CancelRequestOutcome, _>(JobMutationError::NotFound);
            let read = IoCall::Read(vec![(JOB_KEYSPACE, job_record_key(job()))]);
            assert_eq!(operation.next(child(missing)), Ok(Next::Call(read)));
            let answer = operation.next(IoResult::Values(vec![row]));
            (operation, answer)
        };
        assert_eq!(stored(None).1, Ok(Next::Done(false)));
        let (mut operation, answer) = stored(Some(vec![0xff_u8; 3].into()));
        assert_eq!(answer, Ok(Next::Call(signal_call())));
        let failed = operation.next(signalled());
        assert!(matches!(failed, Err(IoError::Storage(_))), "{failed:?}");
    }

    fn signal_call() -> IoCall {
        effect_call(Effect::Job(JobEffect::RequestCancel { job_id: job() }))
    }

    fn signalled() -> IoResult {
        let answer = JobEvent::CancelRequested { signalled: true };
        IoResult::Event(Box::new(Event::Job(answer)))
    }

    // A terminal row is published, and a pending publication arms the settle timer.
    #[test]
    fn pending_publication_rearms() {
        let family = Family::new([1; 32]);
        let mut operation = flag();
        operation.first().expect("the request starts");
        let cancelled = CancelRequestOutcome::Cancelled(record(&family));
        let next = operation.next(child(Ok::<_, JobMutationError>(cancelled)));
        assert!(matches!(next, Ok(Next::Call(IoCall::Child(_)))));
        let pending = operation.next(child(Ok::<_, LifecycleError>(false)));
        assert_eq!(
            pending,
            Ok(Next::Call(effect_call(schedule_terminal_settle(
                SETTLE_RETRY_AFTER
            ))))
        );
        let armed = TaskEvent::TimerScheduled {
            key: TaskKey::SettleJobTerminals,
            after: SETTLE_RETRY_AFTER,
        };
        let armed = IoResult::Event(Box::new(Event::Task(armed)));
        assert_eq!(operation.next(armed), Ok(Next::Done(true)));

        let mut other = flag();
        other.step = FlagStep::Timer;
        let refused = other.next(IoResult::Done);
        assert!(
            matches!(refused, Err(IoError::Unexpected { .. })),
            "{refused:?}"
        );
    }

    // A signed cancel is only a row of this node's outbox. Its timer stopped once it was drained,
    // so without a wake the other holders would not hear of the cancel and could launch the job.
    #[test]
    fn publish_wakes_outbox() {
        let family = Family::new([1; 32]);
        let spec = family.spec();
        let cancel = JobFamilyRecord::Cancel(family.cancel(&spec));
        let auth = crate::tests::records::user_auth();
        let authority = CancelAuthority::Submitter;
        let mut publish = PublishCancelOperation::new(spec, &auth, authority, serving(), 5);
        publish.step = PublishStep::Append;
        let appended = AppendOutcome {
            key: family.sign(&family.holder, cancel).key(),
            digest: [0; 32],
            admission: Admission::Authentic,
            admitted: 1,
            deferred: false,
        };
        assert_eq!(
            publish.next(child(Ok::<_, RecordStoreError>(appended))),
            Ok(Next::Then {
                output: (),
                calls: vec![effect_call(schedule_outbox_drain(Duration::ZERO))],
            })
        );
    }

    // Only flagged rows wake the drain, after the last one was handled.
    #[test]
    fn drain_woken_once() {
        let family = Family::new([1; 32]).family();
        let mut runs = CancelRunsOperation::new(family, serving(), 5);
        runs.pending = Some(vec![job()]);
        let next = runs.next(child(Ok::<_, IoError>(true)));
        assert!(matches!(next, Ok(Next::Call(IoCall::Child(_)))));
        let done = runs.next(child(Ok::<_, IoError>(false)));
        assert_eq!(
            done,
            Ok(Next::Then {
                output: (),
                calls: vec![effect_call(schedule_drain_effect())],
            })
        );
    }

    // Rows that are gone or settled need nothing, so the stop succeeds without a drain wake.
    #[test]
    fn settled_rows_succeed() {
        let family = Family::new([1; 32]).family();
        let mut runs = CancelRunsOperation::new(family, serving(), 5);
        runs.pending = Some(Vec::new());
        assert_eq!(
            runs.next(child(Ok::<_, IoError>(false))),
            Ok(Next::Done(()))
        );
    }

    // A failed row does not stop the next one. The drain wakes for the flagged row before the
    // failure is passed on, and a failure with nothing flagged ends the stop at once.
    #[test]
    fn failed_row_continues() {
        let family = Family::new([1; 32]).family();
        let failed = IoError::Storage(StorageError::WriteError("lost".to_string()));
        let mut runs = CancelRunsOperation::new(family, serving(), 5);
        runs.pending = Some(vec![job()]);
        let next = runs.next(child(Err::<bool, _>(failed.clone())));
        assert!(matches!(next, Ok(Next::Call(IoCall::Child(_)))));
        let wake = effect_call(schedule_drain_effect());
        assert_eq!(
            runs.next(child(Ok::<_, IoError>(true))),
            Ok(Next::Call(wake))
        );
        assert_eq!(runs.next(drain_woken()), Err(failed.clone()));

        let mut runs = CancelRunsOperation::new(family, serving(), 5);
        runs.pending = Some(Vec::new());
        let unflagged = runs.next(child(Err::<bool, _>(failed.clone())));
        assert_eq!(unflagged, Err(failed));
    }

    // The drain wake answers with its timer; another answer is refused.
    #[test]
    fn wake_answer_checked() {
        let family = Family::new([1; 32]).family();
        let waking = || {
            let mut runs = CancelRunsOperation::new(family, serving(), 5);
            runs.waking = Some(IoError::Unfinished);
            runs
        };
        let refused = TaskEvent::Error {
            key: None,
            message: "no task handle".to_string(),
        };
        let refused = IoResult::Event(Box::new(Event::Task(refused)));
        assert_eq!(waking().next(drain_woken()), Err(IoError::Unfinished));
        assert_eq!(waking().next(refused), Err(IoError::Unfinished));
        let other = waking().next(IoResult::Done);
        assert!(
            matches!(other, Err(IoError::Unexpected { .. })),
            "{other:?}"
        );
    }

    // Unreadable receipts leave the local runs unknown, so the stop fails.
    #[test]
    fn unread_receipts_fail() {
        let family = Family::new([1; 32]).family();
        let mut runs = CancelRunsOperation::new(family, serving(), 5);
        assert!(matches!(runs.first(), Ok(Next::Call(IoCall::Child(_)))));
        let unread = Err::<Vec<JobRecordEnvelope>, _>(FamilyReadError::NotFinished);
        let read = StorageError::ReadError(FamilyReadError::NotFinished.to_string());
        assert_eq!(runs.next(child(unread)), Err(IoError::Storage(read)));
    }

    // An execution this node signed a stop record for is not flagged again; one without is.
    #[test]
    fn stopped_run_skipped() {
        let family = Family::new([1; 32]);
        let local = Some((family.target.public(), REALM));
        let stop = |records: Vec<JobRecordEnvelope>| {
            let mut runs = CancelRunsOperation::new(family.family(), local, 5);
            runs.first().expect("the receipts are read");
            let receipts = child(Ok::<_, FamilyReadError>(records.clone()));
            let stops = LoadFamilyOperation::kind(family.family(), JobRecordKind::Stop);
            assert_eq!(runs.next(receipts), Ok(Next::Call(IoCall::child(stops))));
            runs.next(child(Ok::<_, FamilyReadError>(records)))
        };
        assert_eq!(stop(family.stopped_run()), Ok(Next::Done(())));
        let open = stop(family.run(1, 0, PhysicalExecutionState::Succeeded));
        assert!(matches!(open, Ok(Next::Call(IoCall::Child(_)))), "{open:?}");
    }

    fn drain_woken() -> IoResult {
        let scheduled = TaskEvent::TimerScheduled {
            key: TaskKey::DrainJobQueue,
            after: Duration::ZERO,
        };
        IoResult::Event(Box::new(Event::Task(scheduled)))
    }

    // Without a network there is no local executor to stop.
    #[test]
    fn offline_stops_nothing() {
        let family = Family::new([1; 32]).family();
        let mut runs = CancelRunsOperation::new(family, None, 5);
        assert_eq!(runs.first(), Ok(Next::Done(())));
    }

    fn publish(authority: CancelAuthority, local: NodeId) -> (Family, PublishCancelOperation) {
        let family = Family::new([1; 32]);
        let auth = AuthContext::anonymous(REALM);
        let serving = Some((local, REALM));
        let operation = PublishCancelOperation::new(family.spec(), &auth, authority, serving, 5);
        (family, operation)
    }

    fn config(family: &Family) -> IoResult {
        child(Ok::<_, GetConfigError>(family.config.clone()))
    }

    // A holder signs the record; a node outside the family cannot record a deletion.
    #[test]
    fn holder_signs_record() {
        let (family, mut holder) = publish(CancelAuthority::Submitter, node(1));
        holder.seed(7);
        holder.first().expect("the config is read");
        let next = holder.next(config(&family));
        let Ok(Next::Call(IoCall::Effect(effect))) = &next else {
            panic!("{next:?}");
        };
        let Effect::Net(NetEffect::ExecutionSign(claim)) = effect.as_ref() else {
            panic!("not a signing effect: {effect:?}");
        };
        let JobFamilyRecord::Cancel(record) = &claim.record else {
            panic!("not a cancel record");
        };
        assert_eq!(record.cancel_id, Ulid::from_parts(5, 7));
        assert_eq!(record.requested_at_ms, 5);
        let (family, mut outsider) = publish(CancelAuthority::Deletion, node(9));
        outsider.first().expect("the config is read");
        assert!(matches!(
            outsider.next(config(&family)),
            Err(JobRouteError::Unavailable(_))
        ));
    }

    // An expiry is signed by a holder in the submitter's name; any other node publishes nothing.
    #[test]
    fn expiry_names_submitter() {
        let family = Family::new([1; 32]);
        let spec = family.spec();
        let reason = ExpiryReason::Retention;
        let serving = Some((node(1), REALM));
        let mut holder = PublishCancelOperation::expiry(spec.clone(), reason, serving, 5);
        holder.first().expect("the config is read");
        let next = holder.next(config(&family));
        let Ok(Next::Call(IoCall::Effect(effect))) = &next else {
            panic!("{next:?}");
        };
        let Effect::Net(NetEffect::ExecutionSign(claim)) = effect.as_ref() else {
            panic!("not a signing effect: {effect:?}");
        };
        let JobFamilyRecord::Cancel(record) = &claim.record else {
            panic!("not a cancel record");
        };
        let named = (record.requested_by, record.authority);
        assert_eq!(named, (spec.created_by, CancelAuthority::Expiry(reason)));
        let mut outsider = PublishCancelOperation::expiry(spec, reason, Some((node(9), REALM)), 5);
        outsider.first().expect("the config is read");
        assert_eq!(outsider.next(config(&family)), Ok(Next::Done(())));
    }

    // A forwarded cancel tries the next holder until one answers for the family.
    #[test]
    fn forward_tries_holders() {
        let (family, mut outsider) = publish(CancelAuthority::Submitter, node(9));
        outsider.first().expect("the config is read");
        assert!(matches!(
            outsider.next(config(&family)),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let down = Err::<JobRouteOutcome, _>(JobRouteError::Unavailable("down".to_string()));
        assert!(matches!(
            outsider.next(child(down)),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let refused = JobRouteOutcome::Remote(JobResponse::Forbidden);
        assert_eq!(
            outsider.next(child(Ok::<_, JobRouteError>(refused))),
            Err(JobRouteError::Forbidden)
        );
    }

    // No family means the caller's ordinary cancellation applies.
    #[test]
    fn missing_family_none() {
        let auth = AuthContext::anonymous(REALM);
        let mut cancel = CancelFamilyOperation::new(&auth, job(), None, serving(), 5);
        cancel.first().expect("the alias is read");
        let none = child(Ok::<Option<JobFamilyId>, JobRouteError>(None));
        assert_eq!(cancel.next(none), Ok(Next::Done(None)));
    }

    // A family that admitted a cancel gets no second record: a repeat only stops the runs.
    #[test]
    fn repeat_reuses_intent() {
        let family = Family::new([1; 32]);
        let spec = family.spec();
        let auth = AuthContext::new(spec.created_by, REALM);
        let mut cancel = CancelFamilyOperation::new(&auth, job(), None, serving(), 5);
        cancel.step = CancelStep::Projection(family.family());
        let read = Some((projected(&family), spec));
        let stop = IoCall::child(CancelRunsOperation::new(family.family(), serving(), 5));
        assert_eq!(
            cancel.next(child(Ok::<_, JobRouteError>(read))),
            Ok(Next::Call(stop))
        );
    }

    // A failed local stop still asks the remote executor, then answers unavailable.
    #[test]
    fn local_failure_unavailable() {
        let family = Family::new([1; 32]);
        let auth = AuthContext::anonymous(REALM);
        let token = AuthToken::internal(auth.clone());
        let bearer = Some(token.clone());
        let mut cancel = CancelFamilyOperation::new(&auth, job(), bearer, serving(), 5);
        let mut projection = projected(&family).projection.expect("the family projects");
        projection.executions.push(ProjectedExecution {
            execution_id: Ulid::nil(),
            executor_node_id: node(9),
            state: PhysicalExecutionState::Running,
            role: ExecutionRole::Redundant,
            started_at_ms: None,
            observed_at_ms: None,
            result: None,
        });
        cancel.step = CancelStep::Local(Box::new(projection));
        let request = JobRequest::Cancel {
            auth_token: token,
            job_id: job(),
        };
        let route = JobRouteOperation::new(REALM, node(1), job(), Some(request));
        let remote = IoCall::child(route.with_responder(Some(node(9))));
        let failed = IoError::Storage(StorageError::WriteError("lost".to_string()));
        assert_eq!(
            cancel.next(child(Err::<(), _>(failed))),
            Ok(Next::Call(remote))
        );
        let down = Err::<JobRouteOutcome, _>(JobRouteError::Unavailable("down".to_string()));
        let answered = cancel.next(child(down));
        assert!(
            matches!(answered, Err(JobRouteError::Unavailable(_))),
            "{answered:?}"
        );
    }

    /// The family as read after its cancel was admitted.
    fn projected(family: &Family) -> ProjectedFamily {
        let spec = family.spec();
        let claim = JobFamilyRecord::Claim(family.claim(&spec));
        let cancel = JobFamilyRecord::Cancel(family.cancel(&spec));
        let records = [
            family.sign(&family.holder, claim),
            family.sign(&family.holder, cancel),
        ];
        let projection = reduce_family(family.family(), &records);
        ProjectedFamily {
            family: family.family(),
            revision: 0,
            projection: projection.expect("the records reduce"),
            truncated: false,
            cached: false,
        }
    }

    // A plugin task's account cancels only through the receiver that admission checked.
    #[test]
    fn task_needs_receiver() {
        let mut spec = Family::new([1; 32]).spec();
        assert!(submitter_from(&spec, node(9)));
        let work = "aruna-engine.org/plugin-work".to_string();
        spec.payload.tags.insert(work, Ulid::nil().to_string());
        assert!(submitter_from(&spec, spec.ingress_node_id));
        assert!(!submitter_from(&spec, node(9)));
    }

    // Only the submitter may delete the record of a run.
    #[test]
    fn deletion_needs_submitter() {
        let family = Family::new([1; 32]);
        let auth = AuthContext::anonymous(REALM);
        let mut deletion = PublishDeletionOperation::new(&auth, job(), serving(), 5);
        deletion.first().expect("the family is read");
        let projected = crate::jobs::records::project::ProjectedFamily {
            family: family.family(),
            revision: 0,
            projection: None,
            truncated: false,
            cached: false,
        };
        let read = Some((projected, family.spec()));
        assert_eq!(
            deletion.next(child(Ok::<_, JobRouteError>(read))),
            Err(JobRouteError::NotFound)
        );
    }
}
