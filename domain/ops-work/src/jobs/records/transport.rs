//! Serves job record and launch offer messages from other realm nodes.
//! A relaying peer is authenticated on its own and is never treated as the record author.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, FetchCursor, JobRecordFrame, LaunchFrame, NetEffect, PageLimit};
use aruna_core::events::{Event, JobRecordPage, JobRecordRejection, LaunchDecline, NetEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::FAMILY_RECORD_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::placement::{holds_placement, left_in_cutover, retained_departing_holder};
use aruna_core::structs::execution::job::family::{
    JobFamilyId, JobFamilyRecord, JobRecordEnvelope, JobRecordError, JobRecordKind, LaunchIntent,
    PhysicalExecutionState, SubmissionId,
};
use aruna_core::structs::execution::job::membership::{Membership, membership};
use aruna_core::structs::execution::job::record_keys::{cursor_of, id_key, record_key};
use aruna_core::structs::execution::job::record_rows::{PendingNeed, from_bytes};
use aruna_core::structs::identity::group_delete::GroupWriteError;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::placement::record::PlacementRef;
use tracing::warn;
use ulid::Ulid;

use super::RecordStoreError;
use super::admit::Admission;
use super::append::{AppendOutcome, AppendRecordConfig, AppendRecordOperation, RecordOrigin};
use super::audit::{AuditPage, AuditScope, FamilyAuditConfig, FamilyAuditOperation};
use super::family::{FamilyReadError, LoadFamilyOperation};
use super::pages::{KeepPagesOperation, PageReadError, ServingNode};
use crate::jobs::lifecycle::LifecycleError;
use crate::jobs::lifecycle::cancel::CancelRunsOperation;
use crate::jobs::lifecycle::launch_admit::{
    AdmitLaunchOperation, LaunchDecision, LaunchNode, LaunchUndecided,
};
use crate::jobs::lifecycle::membership::MembershipViewOperation;
use crate::jobs::lifecycle::witness::arm::ArmFamilyOperation;
use aruna_core::metadata::protocol::{
    JobPageReply, MetadataTransportMessage, transport_message_kind,
};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::realm::load_config::config_unavailable;
use aruna_ops_identity::secrets::owner::WriterView;

/// Serves one inbound record publish or page request from an authenticated peer. This node
/// must hold the family's placement, and the peer must be a sync-eligible node of this realm.
#[derive(Debug, PartialEq)]
pub struct ServeRecordOperation {
    peer: NodeId,
    placement: PlacementRef,
    request: Option<RecordRequest>,
    serving: ServingNode,
    now_ms: u64,
    /// Whether the peer asked for a page, which picks the answer's form.
    paging: bool,
    /// Whether the peer hands its records over and vouches for their authors.
    handover: bool,
    rejected: Option<String>,
    accepted: Option<Box<Accepted>>,
    /// Whether the record is a receipt or an update, whose publisher is the executor.
    executing: bool,
    /// The family's cancel, for the executor once the runs here were stopped.
    cancel: Option<Box<JobRecordFrame>>,
    step: ServeStep,
}

#[derive(Debug, PartialEq)]
enum ServeStep {
    Config,
    /// The membership view, for the schedulers of the launches sent along with a receipt.
    Members,
    Append,
    Dashboard,
    Armed,
    /// The stored spec a record names, then the stored launch a receipt binds.
    BoundSpec {
        digest: [u8; 32],
        launch: Option<Ulid>,
    },
    BoundLaunch,
    Pages,
    Cancels,
    Stopped,
    Audit,
}

type ServeNext = Result<Next<MetadataTransportMessage>, IoError>;

impl Operation for ServeRecordOperation {
    type Output = MetadataTransportMessage;
    type Error = IoError;

    fn first(&mut self) -> ServeNext {
        if let Some(kind) = self.rejected.take() {
            return Ok(Next::Done(MetadataTransportMessage::Reject(format!(
                "unexpected job record request {kind}"
            ))));
        }
        let Some((_, realm_id)) = self.serving else {
            return self.fail(ServeError::Unavailable);
        };
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(realm_id))))
    }

    fn next(&mut self, result: IoResult) -> ServeNext {
        match self.step {
            ServeStep::Config => match result.child::<RealmConfigDocument, GetConfigError>()? {
                Ok(config) => self.configured(config),
                Err(error) => {
                    config_unavailable(&error);
                    self.fail(ServeError::Unavailable)
                }
            },
            ServeStep::Members => {
                let Some(RecordRequest::Publish(record, attached)) = self.request.take() else {
                    return Err(IoError::Unfinished);
                };
                let Ok(Some(view)) = result.child::<Option<WriterView>, IoError>()? else {
                    return self.fail(ServeError::Unavailable);
                };
                let mut launches = attached.iter().filter_map(launch_of);
                let checked = launches.try_for_each(|launch| scheduler_member(&view, launch));
                match checked {
                    Ok(()) => self.append(*record, attached),
                    Err(error) => self.fail(error),
                }
            }
            ServeStep::Append => match result.child::<AppendOutcome, RecordStoreError>()? {
                Ok(outcome) => self.appended(outcome),
                Err(error) => self.fail(append_failure(error)),
            },
            ServeStep::Dashboard => match result.event()? {
                Event::Net(NetEvent::Recorded) => self.notified(),
                other => Err(IoError::Unexpected {
                    expected: "NetEvent::Recorded",
                    got: other.label(),
                }),
            },
            ServeStep::Armed => {
                // Left unacknowledged, the publisher retries and the retry arms it again.
                if let Err(error) = result.child::<(), LifecycleError>()? {
                    warn!(error = %error, "Witness deadline was not armed");
                    return self.fail(ServeError::Unavailable);
                }
                self.settle()
            }
            ServeStep::BoundSpec { digest, launch } => {
                let Ok(specs) = result.child::<Vec<JobRecordEnvelope>, FamilyReadError>()? else {
                    return self.fail(ServeError::Unavailable);
                };
                let named = (specs.into_iter().map(|envelope| envelope.record))
                    .filter(|record| named_spec(record, digest));
                self.keep_bound(named)?;
                self.read_bound(Bound { spec: None, launch })
            }
            ServeStep::BoundLaunch => {
                let value = result.value()?;
                let stored = value.map(|value| from_bytes::<JobRecordEnvelope>(&value));
                let Ok(stored) = stored.transpose() else {
                    return self.fail(ServeError::Unavailable);
                };
                self.keep_bound(stored.map(|envelope| envelope.record))?;
                self.settle()
            }
            ServeStep::Pages => match result.child::<(), PageReadError>()? {
                Ok(()) => self.settle(),
                Err(error) => {
                    warn!(error = %error, "Job record input pages unavailable");
                    self.fail(ServeError::Unavailable)
                }
            },
            ServeStep::Cancels => {
                match result.child::<Vec<JobRecordEnvelope>, FamilyReadError>()? {
                    Ok(cancels) => self.cancels_read(cancels),
                    Err(_) => self.fail(ServeError::Unavailable),
                }
            }
            ServeStep::Stopped => match result.child::<(), IoError>()? {
                Ok(()) => match self.cancel.take() {
                    Some(cancel) => Ok(Next::Done(MetadataTransportMessage::CancelledJobRecord {
                        cancel,
                    })),
                    None => self.accepted_ok(),
                },
                // Left unacknowledged, the publisher retries and the retry stops the runs again.
                Err(error) => {
                    warn!(error = %error, "Local runs of a cancelled family were not stopped");
                    self.fail(ServeError::Unavailable)
                }
            },
            ServeStep::Audit => match result.child::<AuditPage, RecordStoreError>()? {
                Ok(audit) => Ok(Next::Done(page_answer(audit_reply(audit)))),
                Err(error) => {
                    warn!(error = %error, "Job record page read failed");
                    self.fail(ServeError::Unavailable)
                }
            },
        }
    }
}

impl ServeRecordOperation {
    pub fn new(
        peer: NodeId,
        message: MetadataTransportMessage,
        serving: ServingNode,
        now_ms: u64,
    ) -> Self {
        let handover = matches!(message, MetadataTransportMessage::HandoverJobRecord { .. });
        let (placement, request, rejected) = match message {
            MetadataTransportMessage::ForwardJobRecord {
                placement,
                record,
                attached,
            }
            | MetadataTransportMessage::HandoverJobRecord {
                placement,
                record,
                attached,
            } => (
                placement,
                Some(RecordRequest::Publish(record, attached)),
                None,
            ),
            MetadataTransportMessage::ForwardRecordPage {
                placement,
                submission_id,
                request_digest,
                cursor,
                limit,
                left_in,
            } => {
                let page = PageRequest {
                    submission_id,
                    request_digest,
                    cursor,
                    limit,
                    left_in,
                };
                (placement, Some(RecordRequest::Page(page)), None)
            }
            other => {
                let kind = transport_message_kind(&other).to_string();
                (PlacementRef::NIL, None, Some(kind))
            }
        };
        Self {
            peer,
            placement,
            paging: matches!(request, Some(RecordRequest::Page(_))),
            handover,
            request,
            serving,
            now_ms,
            rejected,
            accepted: None,
            executing: false,
            cancel: None,
            step: ServeStep::Config,
        }
    }

    fn fail(&self, error: ServeError) -> ServeNext {
        Ok(Next::Done(match self.paging {
            true => page_answer(Err(error)),
            false => record_answer(Err(error)),
        }))
    }

    fn accepted_ok(&self) -> ServeNext {
        Ok(Next::Done(record_answer(Ok(()))))
    }

    /// Checks this node's authority, and that the family placement it derives itself is the
    /// one the requester named. `left_in` is the cutover a page question names.
    fn authorized(
        &self,
        config: &RealmConfigDocument,
        submission: SubmissionId,
        left_in: Option<Ulid>,
    ) -> Result<(), ServeError> {
        let (local, _) = self.serving.ok_or(ServeError::Unavailable)?;
        let eligible = config
            .sync_eligible_nodes()
            .is_ok_and(|nodes| nodes.contains(&self.peer));
        if !eligible {
            return Err(ServeError::Refused(JobRecordRejection::Unauthorized));
        }
        let answers = match left_in {
            Some(cutover) => left_in_cutover(config, &self.placement, cutover, local),
            // A former holder still reads its pages out, but takes no records any more.
            None => {
                holds_placement(config, &self.placement, local)
                    || (self.paging && retained_departing_holder(config, &self.placement, local))
            }
        };
        if !answers {
            return Err(ServeError::Refused(JobRecordRejection::NotHolder));
        }
        let derived = config
            .family_placement(submission)
            .map_err(|_| ServeError::Refused(JobRecordRejection::NotHolder))?;
        if derived != self.placement {
            return Err(ServeError::Refused(JobRecordRejection::Invalid));
        }
        Ok(())
    }

    fn configured(&mut self, config: RealmConfigDocument) -> ServeNext {
        let Some(request) = self.request.take() else {
            return Err(IoError::Unfinished);
        };
        match request {
            RecordRequest::Publish(record, attached) => {
                let family = record.envelope().family();
                if let Err(error) = self.authorized(&config, family.submission_id, None) {
                    return self.fail(error);
                }
                if !attached.iter().any(|frame| launch_of(frame).is_some()) {
                    return self.append(*record, attached);
                }
                let Some((_, realm_id)) = self.serving else {
                    return self.fail(ServeError::Unavailable);
                };
                self.request = Some(RecordRequest::Publish(record, attached));
                self.step = ServeStep::Members;
                let view = MembershipViewOperation::new(realm_id);
                Ok(Next::Call(IoCall::child(view)))
            }
            RecordRequest::Page(request) => {
                let left_in = request.left_in;
                if let Err(error) = self.authorized(&config, request.submission_id, left_in) {
                    return self.fail(error);
                }
                let scope = match request.request_digest {
                    Some(request_digest) => AuditScope::Family(JobFamilyId {
                        submission_id: request.submission_id,
                        request_digest,
                    }),
                    None => AuditScope::Submission(request.submission_id),
                };
                self.step = ServeStep::Audit;
                let audit = FamilyAuditOperation::new(FamilyAuditConfig {
                    scope,
                    cursor: request.cursor,
                    limit: request.limit,
                });
                Ok(Next::Call(IoCall::child(audit)))
            }
        }
    }

    fn append(&mut self, record: JobRecordFrame, attached: Vec<JobRecordFrame>) -> ServeNext {
        let Some((local, realm_id)) = self.serving else {
            return self.fail(ServeError::Unavailable);
        };
        let envelope = record.envelope();
        let family = envelope.family();
        // The pages of an attached spec or launch are held before the offer is acknowledged too.
        let paged = (attached.iter().map(JobRecordFrame::envelope))
            .chain([envelope])
            .filter(|bound| bound.family() == family && binds_pages(&bound.record))
            .map(|bound| bound.record.clone())
            .collect();
        let launch = match &envelope.record {
            JobFamilyRecord::Receipt(receipt) => Some(receipt.launch_id),
            _ => None,
        };
        let bound = Bound {
            spec: envelope.record.bound_spec_digest(),
            launch,
        };
        self.accepted = Some(Box::new(Accepted {
            family,
            admission: Admission::Duplicate,
            rearms: rearms_witness(envelope),
            paged,
            bound: Some(bound),
        }));
        let kind = envelope.kind();
        self.executing = matches!(kind, JobRecordKind::Receipt | JobRecordKind::Update);
        self.step = ServeStep::Append;
        let origin = match self.handover {
            true => RecordOrigin::Handover(self.peer),
            false => RecordOrigin::Peer(self.peer),
        };
        let append = AppendRecordOperation::new(AppendRecordConfig {
            realm_id,
            local_node_id: local,
            record,
            local: None,
            origin,
            now_ms: self.now_ms,
        });
        let attached = attached.into_iter().map(JobRecordFrame::into_inner);
        let append = append.attach(attached.collect());
        Ok(Next::Call(IoCall::child(append)))
    }

    fn accepted(&mut self) -> Result<&mut Accepted, IoError> {
        self.accepted.as_deref_mut().ok_or(IoError::Unfinished)
    }

    fn appended(&mut self, outcome: AppendOutcome) -> ServeNext {
        let authentic = matches!(outcome.admission, Admission::Authentic);
        // The record may be stored without its witness round: by a question to a former holder,
        // or by an earlier publish whose deadline was not armed.
        let again = matches!(outcome.admission, Admission::Duplicate);
        self.accepted()?.admission = outcome.admission;
        if again {
            return self.notified();
        }
        if !authentic {
            return self.settle();
        }
        self.step = ServeStep::Dashboard;
        let changed = Effect::Net(NetEffect::DashboardChanged);
        Ok(Next::Call(IoCall::Effect(Box::new(changed))))
    }

    fn notified(&mut self) -> ServeNext {
        let (family, rearms) = {
            let accepted = self.accepted()?;
            (accepted.family, accepted.rearms)
        };
        let (true, Some((local, realm_id))) = (rearms, self.serving) else {
            return self.settle();
        };
        self.step = ServeStep::Armed;
        let arm = ArmFamilyOperation::new(family, local, realm_id, self.now_ms);
        Ok(Next::Call(IoCall::child(arm)))
    }

    /// The publisher retries until this holder keeps the pages the record binds.
    fn settle(&mut self) -> ServeNext {
        let serving = self.serving;
        let peer = self.peer;
        let accepted = self.accepted()?;
        if let Some(refusal) = admission_refusal(&accepted.admission) {
            return self.fail(refusal);
        }
        if let Some(bound) = accepted.bound.take() {
            return self.read_bound(bound);
        }
        if let Some(record) = accepted.paged.pop() {
            self.step = ServeStep::Pages;
            let keep = KeepPagesOperation::new(&record, peer, serving);
            return Ok(Next::Call(IoCall::child(keep)));
        }
        self.read_cancels()
    }

    fn read_bound(&mut self, bound: Bound) -> ServeNext {
        let family = self.accepted()?.family;
        if let Some(digest) = bound.spec {
            self.step = ServeStep::BoundSpec {
                digest,
                launch: bound.launch,
            };
            let specs = LoadFamilyOperation::kind(family, JobRecordKind::Spec);
            return Ok(Next::Call(IoCall::child(specs)));
        }
        let Some(launch_id) = bound.launch else {
            return self.settle();
        };
        self.step = ServeStep::BoundLaunch;
        let key = id_key(&family, JobRecordKind::Launch, launch_id.to_bytes(), 0);
        let row = (FAMILY_RECORD_KEYSPACE, record_key(&key));
        Ok(Next::Call(IoCall::Read(vec![row])))
    }

    /// Adds the stored records that carry input pages to those kept before the answer.
    fn keep_bound(
        &mut self,
        records: impl IntoIterator<Item = JobFamilyRecord>,
    ) -> Result<(), IoError> {
        let accepted = self.accepted()?;
        for record in records.into_iter().filter(binds_pages) {
            if !accepted.paged.contains(&record) {
                accepted.paged.push(record);
            }
        }
        Ok(())
    }

    fn read_cancels(&mut self) -> ServeNext {
        let family = self.accepted()?.family;
        self.step = ServeStep::Cancels;
        let read = LoadFamilyOperation::kind(family, JobRecordKind::Cancel);
        Ok(Next::Call(IoCall::child(read)))
    }

    /// Admission may promote a pending cancel, and retries must reapply its side effect.
    fn cancels_read(&mut self, cancels: Vec<JobRecordEnvelope>) -> ServeNext {
        let Some(cancel) = cancels.into_iter().next() else {
            return self.accepted_ok();
        };
        if self.executing {
            self.cancel = JobRecordFrame::new(cancel).ok().map(Box::new);
        }
        let family = self.accepted()?.family;
        self.step = ServeStep::Stopped;
        let cancel = CancelRunsOperation::new(family, self.serving, self.now_ms);
        Ok(Next::Call(IoCall::child(cancel)))
    }
}

/// Serves one inbound launch offer. The offer is bounded and kind-checked at decode; admission,
/// reservation and receipt are the target's own decision. An undecidable offer is answered as
/// unavailable so the scheduler can retry. `node` is `None` on a node without a network.
#[derive(Debug, PartialEq)]
pub struct ServeLaunchOperation {
    peer: NodeId,
    offer: Option<(LaunchFrame, LaunchNode)>,
    admitting: bool,
}

type LaunchNext = Result<Next<MetadataTransportMessage>, IoError>;

impl Operation for ServeLaunchOperation {
    type Output = MetadataTransportMessage;
    type Error = IoError;

    fn first(&mut self) -> LaunchNext {
        let Some((_, node)) = self.offer.as_ref() else {
            return launch_unavailable();
        };
        let read = GetConfigOperation::new(node.realm_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> LaunchNext {
        if self.admitting {
            return match result.child::<LaunchDecision, LaunchUndecided>()? {
                Ok(Ok(receipt)) => Ok(Next::Done(MetadataTransportMessage::ForwardedLaunchOffer {
                    result: Ok(Box::new(receipt)),
                })),
                Ok(Err(reason)) => Ok(Next::Done(MetadataTransportMessage::ForwardedLaunchOffer {
                    result: Err(reason),
                })),
                Err(_) => launch_unavailable(),
            };
        }
        let config = match result.child::<RealmConfigDocument, GetConfigError>()? {
            Ok(config) => config,
            Err(error) => {
                config_unavailable(&error);
                return launch_unavailable();
            }
        };
        let eligible = config
            .sync_eligible_nodes()
            .is_ok_and(|nodes| nodes.contains(&self.peer));
        if !eligible {
            return Ok(Next::Done(MetadataTransportMessage::ForwardedLaunchOffer {
                result: Err(LaunchDecline::Unauthorized),
            }));
        }
        let Some((launch, node)) = self.offer.take() else {
            return Err(IoError::Unfinished);
        };
        self.admitting = true;
        let admit = AdmitLaunchOperation::new(launch, node);
        Ok(Next::Call(IoCall::child(admit)))
    }
}

impl ServeLaunchOperation {
    pub fn new(peer: NodeId, launch: LaunchFrame, node: Option<LaunchNode>) -> Self {
        Self {
            peer,
            offer: node.map(|node| (launch, node)),
            admitting: false,
        }
    }
}

#[derive(Debug, PartialEq)]
struct PageRequest {
    submission_id: SubmissionId,
    request_digest: Option<[u8; 32]>,
    cursor: Option<FetchCursor>,
    limit: PageLimit,
    left_in: Option<Ulid>,
}

/// What a peer asks of this holder.
#[derive(Debug, PartialEq)]
enum RecordRequest {
    /// A record with the records sent along with it.
    Publish(Box<JobRecordFrame>, Vec<JobRecordFrame>),
    Page(PageRequest),
}

/// A refusal this node stands behind, or a local failure that says nothing
/// about the record. A transient local failure must never be answered as a
/// definitive refusal: the publisher would stop retrying a valid record.
#[derive(Debug, PartialEq)]
enum ServeError {
    Refused(JobRecordRejection),
    Unavailable,
}

/// What a stored record still requires of this node.
#[derive(Debug, PartialEq)]
struct Accepted {
    family: JobFamilyId,
    admission: Admission,
    rearms: bool,
    /// The records whose input pages this holder keeps before it acknowledges.
    paged: Vec<JobFamilyRecord>,
    /// The stored records the record binds, read once for their pages: a retry may no longer
    /// attach the spec or launch an earlier offer stored.
    bound: Option<Bound>,
}

#[derive(Debug, PartialEq)]
struct Bound {
    spec: Option<[u8; 32]>,
    launch: Option<Ulid>,
}

fn record_answer(result: Result<(), ServeError>) -> MetadataTransportMessage {
    match result {
        Ok(()) => MetadataTransportMessage::ForwardedJobRecord { result: Ok(()) },
        Err(ServeError::Refused(reason)) => MetadataTransportMessage::ForwardedJobRecord {
            result: Err(reason),
        },
        Err(ServeError::Unavailable) => MetadataTransportMessage::ForwardedWriteUnavailable,
    }
}

fn page_answer(result: Result<JobPageReply, ServeError>) -> MetadataTransportMessage {
    match result {
        Ok(reply) => MetadataTransportMessage::ForwardedRecordPage { result: Ok(reply) },
        Err(ServeError::Refused(reason)) => MetadataTransportMessage::ForwardedRecordPage {
            result: Err(reason),
        },
        Err(ServeError::Unavailable) => MetadataTransportMessage::ForwardedWriteUnavailable,
    }
}

/// The page a peer gets from one audit read. It ends before a record that no longer fits, and its
/// cursor goes on from there.
fn audit_reply(audit: AuditPage) -> Result<JobPageReply, ServeError> {
    let frames: Vec<JobRecordFrame> = audit
        .records
        .into_iter()
        .filter_map(|envelope| JobRecordFrame::new(envelope).ok())
        .collect();
    let read = frames.len();
    let refused = |error| {
        warn!(error = %error, "Job record page exceeds its bound");
        ServeError::Unavailable
    };
    let page = JobRecordPage::leading(frames).map_err(refused)?;
    let next = match page.records().last() {
        Some(last) if page.records().len() < read => {
            Some(cursor_of(&last.envelope().key()).map_err(refused)?)
        }
        _ => audit.next,
    };
    Ok(JobPageReply { page, next })
}

fn append_failure(error: RecordStoreError) -> ServeError {
    if matches!(
        error,
        RecordStoreError::GroupWrite(GroupWriteError::Deleted)
    ) {
        return ServeError::Refused(JobRecordRejection::Unauthorized);
    }
    warn!(error = %error, "Job record append failed");
    ServeError::Unavailable
}

/// What an admission verdict tells the publisher; `None` for a stored record.
fn admission_refusal(admission: &Admission) -> Option<ServeError> {
    match admission {
        Admission::Authentic | Admission::Duplicate => None,
        Admission::Local
        | Admission::Pending(
            PendingNeed::Evidence(_) | PendingNeed::LocalView | PendingNeed::HolderView,
        )
        | Admission::PendingFull
        | Admission::Pruning => Some(ServeError::Unavailable),
        Admission::SpecNeeded => Some(ServeError::Refused(JobRecordRejection::SpecNeeded)),
        Admission::Stale => Some(ServeError::Refused(JobRecordRejection::StaleFamily)),
        Admission::Pruned => Some(ServeError::Refused(JobRecordRejection::FamilyPruned)),
        Admission::Conflict => Some(ServeError::Refused(JobRecordRejection::Conflict)),
        Admission::Rejected(
            JobRecordError::BadSignature
            | JobRecordError::WrongPublisher(_)
            | JobRecordError::NotHolder(_)
            | JobRecordError::Unauthorized,
        ) => Some(ServeError::Refused(JobRecordRejection::Unauthorized)),
        Admission::Rejected(_) => Some(ServeError::Refused(JobRecordRejection::Invalid)),
    }
}

fn launch_of(frame: &JobRecordFrame) -> Option<&LaunchIntent> {
    match &frame.envelope().record {
        JobFamilyRecord::Launch(launch) => Some(launch),
        _ => None,
    }
}

/// A launch sent along with its receipt names a scheduler that had an open membership interval
/// at the launch's clock; it may have left since.
fn scheduler_member(view: &WriterView, launch: &LaunchIntent) -> Result<(), ServeError> {
    let cited = &launch.config_clock;
    match membership(
        launch.scheduler_node_id,
        cited,
        &view.intervals,
        &view.clock,
    ) {
        Membership::Open | Membership::Left => Ok(()),
        Membership::Unknown => Err(ServeError::Unavailable),
        Membership::Absent => Err(ServeError::Refused(JobRecordRejection::Unauthorized)),
    }
}

fn named_spec(record: &JobFamilyRecord, digest: [u8; 32]) -> bool {
    matches!(record, JobFamilyRecord::Spec(spec) if spec.spec_digest == digest)
}

fn binds_pages(record: &JobFamilyRecord) -> bool {
    match record {
        JobFamilyRecord::Spec(spec) => spec.input_pages.is_some(),
        JobFamilyRecord::Launch(launch) => launch.input_pages.is_some(),
        _ => false,
    }
}

/// Records that must schedule a witness round here: a claim makes this holder a
/// witness, a cancellation stops the round it armed, and an execution that ended
/// in an infrastructure error leaves the family to be planned again.
fn rearms_witness(envelope: &JobRecordEnvelope) -> bool {
    match &envelope.record {
        JobFamilyRecord::Claim(_) | JobFamilyRecord::Cancel(_) => true,
        JobFamilyRecord::Update(update) => update.state == PhysicalExecutionState::Error,
        _ => false,
    }
}

fn launch_unavailable() -> LaunchNext {
    Ok(Next::Done(
        MetadataTransportMessage::ForwardedWriteUnavailable,
    ))
}

#[cfg(test)]
mod pure_tests {
    use std::time::Duration;

    use super::*;
    use crate::jobs::job::reads::tests::{child, is_child};
    use crate::jobs::lifecycle::cancel::FlagRunOperation;
    use crate::jobs::store::job_calls::CancelRequestOutcome;
    use crate::jobs::store::mutation_error::JobMutationError;
    use crate::jobs::submit::schedule_drain_effect;
    use crate::tests::records::{CUTOVER, Family, node};
    use aruna_core::jobs::JobEvent;
    use aruna_core::structs::execution::job::family::JobRecordBody;
    use aruna_core::structs::execution::job::identity::JobId;
    use aruna_core::task::{TaskEvent, TaskKey};

    fn record_request(family: &Family) -> MetadataTransportMessage {
        let spec = family.spec();
        let envelope = family.sign(&family.holder, JobFamilyRecord::Spec(Box::new(spec)));
        MetadataTransportMessage::ForwardJobRecord {
            placement: family.placement,
            attached: Vec::new(),
            record: Box::new(JobRecordFrame::new(envelope).expect("bounded record")),
        }
    }

    fn serving() -> ServingNode {
        Some((node(1), crate::tests::records::REALM))
    }

    // Another message kind is rejected, and without a network nothing is answered for.
    #[test]
    fn unserved_requests_answered() {
        let other = MetadataTransportMessage::ForwardedWriteUnavailable;
        let mut serve = ServeRecordOperation::new(node(2), other, serving(), 5);
        assert!(matches!(
            serve.first(),
            Ok(Next::Done(MetadataTransportMessage::Reject(_)))
        ));
        let family = Family::new([14u8; 32]);
        let mut serve = ServeRecordOperation::new(node(2), record_request(&family), None, 5);
        assert_eq!(
            serve.first().unwrap(),
            Next::Done(MetadataTransportMessage::ForwardedWriteUnavailable)
        );
    }

    // A peer outside the realm's sync set is refused before anything is stored.
    #[test]
    fn outsider_refused() {
        let family = Family::new([15u8; 32]);
        let mut serve = ServeRecordOperation::new(node(9), record_request(&family), serving(), 5);
        assert!(is_child(&serve.first().unwrap()));
        let config = child(Ok::<_, GetConfigError>(family.config.clone()));
        assert_eq!(
            serve.next(config).unwrap(),
            Next::Done(MetadataTransportMessage::ForwardedJobRecord {
                result: Err(JobRecordRejection::Unauthorized),
            })
        );
    }

    // A former holder reads its pages out until it handed everything over. It answers a question
    // that names the cutover only once its own config shows it, and it takes no more records.
    #[test]
    fn former_holder_answers() {
        let fresh = || Family::new([25u8; 32]);
        let answer = |family: &Family, left_in, publish: bool| {
            let message = match publish {
                true => record_request(family),
                false => MetadataTransportMessage::ForwardRecordPage {
                    placement: family.placement,
                    submission_id: family.submission_id,
                    request_digest: None,
                    cursor: None,
                    limit: PageLimit::default(),
                    left_in,
                },
            };
            let mut serve = ServeRecordOperation::new(node(3), message, serving(), 5);
            serve.first().expect("the config is read");
            let config = child(Ok::<_, GetConfigError>(family.config.clone()));
            is_child(&serve.next(config).expect("the request is judged"))
        };
        let moved = fresh().moved(&[1, 2], &[3]);
        assert!(answer(&moved, Some(CUTOVER), false));
        assert!(answer(&moved, None, false));
        assert!(!answer(&moved, None, true));
        let drained = moved.drained(1);
        assert!(answer(&drained, Some(CUTOVER), false));
        assert!(!answer(&drained, None, false));
        // Before the cutover is visible here, this node may still admit the asked family.
        assert!(!answer(&fresh(), Some(CUTOVER), false));
        assert!(answer(&fresh(), None, false));
        let kept = fresh().moved(&[1, 2], &[1, 3]);
        assert!(!answer(&kept, Some(CUTOVER), false));
    }

    // A claim stored here before still gets its witness round, and is not confirmed without one.
    #[test]
    fn stored_claim_rearmed() {
        let family = Family::new([26u8; 32]);
        let settled = |handover| {
            let mut serve =
                ServeRecordOperation::new(node(2), record_request(&family), serving(), 5);
            serve.handover = handover;
            serve.accepted = Some(Box::new(Accepted {
                family: family.family(),
                admission: Admission::Duplicate,
                rearms: true,
                paged: Vec::new(),
                bound: None,
            }));
            let claim = family.sign(
                &family.holder,
                JobFamilyRecord::Claim(family.claim(&family.spec())),
            );
            let outcome = AppendOutcome {
                key: claim.key(),
                digest: [0; 32],
                admission: Admission::Duplicate,
                admitted: 0,
                deferred: false,
            };
            serve.appended(outcome).expect("the claim is settled");
            assert_eq!(serve.step, ServeStep::Armed);
            serve
        };
        for handover in [true, false] {
            let armed = child(Ok::<_, LifecycleError>(()));
            assert!(is_child(&settled(handover).next(armed).unwrap()));
            let failed = child(Err::<(), _>(LifecycleError::NotHolder));
            assert_eq!(
                settled(handover).next(failed).unwrap(),
                Next::Done(MetadataTransportMessage::ForwardedWriteUnavailable)
            );
        }
    }

    // A deleted group refuses the record, while other store failures stay retryable.
    #[test]
    fn append_failures_mapped() {
        assert_eq!(
            append_failure(RecordStoreError::GroupWrite(GroupWriteError::Deleted)),
            ServeError::Refused(JobRecordRejection::Unauthorized)
        );
        assert_eq!(
            append_failure(RecordStoreError::NotFinished),
            ServeError::Unavailable
        );
    }

    // Only a stored record passes; pending and conflicting ones answer the publisher.
    #[test]
    fn admission_verdicts_mapped() {
        assert_eq!(admission_refusal(&Admission::Duplicate), None);
        assert_eq!(
            admission_refusal(&Admission::PendingFull),
            Some(ServeError::Unavailable)
        );
        assert_eq!(
            admission_refusal(&Admission::Conflict),
            Some(ServeError::Refused(JobRecordRejection::Conflict))
        );
        // A family being pruned is asked again; a missing, stale or pruned spec is refused.
        assert_eq!(
            admission_refusal(&Admission::Pruning),
            Some(ServeError::Unavailable)
        );
        for (admission, reason) in [
            (Admission::SpecNeeded, JobRecordRejection::SpecNeeded),
            (Admission::Stale, JobRecordRejection::StaleFamily),
            (Admission::Pruned, JobRecordRejection::FamilyPruned),
        ] {
            let refused = Some(ServeError::Refused(reason));
            assert_eq!(admission_refusal(&admission), refused);
        }
    }

    // A stored record with a cancel on file stops the local runs before it is acknowledged.
    #[test]
    fn stored_record_settles() {
        let family = Family::new([16u8; 32]);
        let mut serve = ServeRecordOperation::new(node(2), record_request(&family), serving(), 5);
        serve.accepted = Some(Box::new(Accepted {
            family: family.family(),
            admission: Admission::Duplicate,
            rearms: false,
            paged: Vec::new(),
            bound: None,
        }));
        assert!(is_child(&serve.settle().unwrap()));
        assert_eq!(serve.step, ServeStep::Cancels);
        let spec = family.spec();
        let cancel = family.sign(
            &family.holder,
            JobFamilyRecord::Cancel(family.cancel(&spec)),
        );
        let cancels = child(Ok::<_, FamilyReadError>(vec![cancel]));
        assert!(is_child(&serve.next(cancels).unwrap()));
        assert_eq!(serve.step, ServeStep::Stopped);
        let stopped = child(Ok::<_, IoError>(()));
        assert_eq!(
            serve.next(stopped).unwrap(),
            Next::Done(MetadataTransportMessage::ForwardedJobRecord { result: Ok(()) })
        );
    }

    /// The reply to the executor's `record` by a holder that stores `cancels` of its family.
    fn reply(
        family: &Family,
        record: &JobRecordEnvelope,
        cancels: &[JobRecordEnvelope],
    ) -> MetadataTransportMessage {
        let request = MetadataTransportMessage::ForwardJobRecord {
            placement: family.placement,
            attached: Vec::new(),
            record: Box::new(JobRecordFrame::new(record.clone()).expect("bounded record")),
        };
        let mut serve = ServeRecordOperation::new(family.target.public(), request, serving(), 5);
        serve.first().expect("the config is read");
        let mut answer = child(Ok::<_, GetConfigError>(family.config.clone()));
        loop {
            match serve.next(answer).expect("the answer fits the step") {
                Next::Done(reply) => return reply,
                next => assert!(matches!(next, Next::Call(_)), "{next:?}"),
            }
            answer = match &serve.step {
                ServeStep::Append => child(Ok::<_, RecordStoreError>(AppendOutcome {
                    key: record.key(),
                    digest: [0; 32],
                    admission: Admission::Duplicate,
                    admitted: 0,
                    deferred: false,
                })),
                ServeStep::Armed => child(Ok::<_, LifecycleError>(())),
                ServeStep::BoundSpec { .. } => {
                    child(Ok::<_, FamilyReadError>(Vec::<JobRecordEnvelope>::new()))
                }
                ServeStep::BoundLaunch => IoResult::Values(vec![None]),
                ServeStep::Cancels => child(Ok::<_, FamilyReadError>(cancels.to_vec())),
                ServeStep::Stopped => child(Ok::<_, IoError>(())),
                step => panic!("unexpected step {step:?}"),
            };
        }
    }

    // The executor of a cancelled family gets the cancel record back for a receipt and an update;
    // another record, and every record of an uncancelled family, is answered as before.
    #[test]
    fn executor_gets_cancel() {
        let family = Family::new([24u8; 32]);
        let run = family.run(1, 0, PhysicalExecutionState::Running);
        let (claim, receipt, update) = (&run[1], &run[4], &run[6]);
        let cancel = JobFamilyRecord::Cancel(family.cancel(&family.spec()));
        let cancel = family.sign(&family.holder, cancel);
        let stored = [cancel.clone()];
        let accepted = MetadataTransportMessage::ForwardedJobRecord { result: Ok(()) };
        for record in [receipt, update] {
            let frame = JobRecordFrame::new(cancel.clone()).expect("bounded record");
            let cancelled = MetadataTransportMessage::CancelledJobRecord {
                cancel: Box::new(frame),
            };
            assert_eq!(reply(&family, record, &stored), cancelled);
            assert_eq!(reply(&family, record, &[]), accepted);
        }
        assert_eq!(reply(&family, claim, &stored), accepted);
    }

    // The dashboard notice goes on to the cancels once recorded; another answer is refused.
    #[test]
    fn dashboard_answer_checked() {
        let family = Family::new([22u8; 32]);
        let notifying = || {
            let mut serve =
                ServeRecordOperation::new(node(2), record_request(&family), serving(), 5);
            serve.accepted = Some(Box::new(Accepted {
                family: family.family(),
                admission: Admission::Authentic,
                rearms: false,
                paged: Vec::new(),
                bound: None,
            }));
            serve.step = ServeStep::Dashboard;
            serve
        };
        let mut serve = notifying();
        let recorded = IoResult::Event(Box::new(Event::Net(NetEvent::Recorded)));
        assert!(is_child(&serve.next(recorded).unwrap()));
        assert_eq!(serve.step, ServeStep::Cancels);
        let woken = IoResult::Event(Box::new(Event::Net(NetEvent::InboxWoken)));
        let refused = notifying().next(woken);
        assert!(matches!(refused, Err(IoError::Unexpected { .. })));
        let refused = notifying().next(IoResult::Done);
        assert!(matches!(refused, Err(IoError::Unexpected { .. })));
    }

    // A stop that failed leaves the record unacknowledged so the publisher retries it, and an
    // answer that is not the stop's own result is refused.
    #[test]
    fn failed_stop_unavailable() {
        let family = Family::new([21u8; 32]);
        let stopping = || {
            let mut serve =
                ServeRecordOperation::new(node(2), record_request(&family), serving(), 5);
            serve.step = ServeStep::Stopped;
            serve
        };
        let failed = child(Err::<(), _>(IoError::Aborted));
        let unavailable = MetadataTransportMessage::ForwardedWriteUnavailable;
        assert_eq!(stopping().next(failed), Ok(Next::Done(unavailable)));
        let other = child(Ok::<_, FamilyReadError>(Vec::<JobRecordEnvelope>::new()));
        let refused = stopping().next(other);
        assert!(matches!(refused, Err(IoError::Unexpected { .. })));
        let refused = stopping().next(IoResult::Done);
        assert!(matches!(refused, Err(IoError::Unexpected { .. })));
    }

    // A run whose cancel write failed leaves the record unacknowledged, so the publisher retries
    // it. The stop still flags the other run and wakes the drain for it first.
    #[test]
    fn failed_flag_unacknowledged() {
        let family = Family::new([23u8; 32]);
        let local = Some((family.target.public(), crate::tests::records::REALM));
        let mut serve = ServeRecordOperation::new(node(2), record_request(&family), local, 5);
        serve.accepted = Some(Box::new(Accepted {
            family: family.family(),
            admission: Admission::Duplicate,
            rearms: false,
            paged: Vec::new(),
            bound: None,
        }));
        assert!(is_child(&serve.settle().unwrap()));
        let spec = family.spec();
        let cancel = family.sign(
            &family.holder,
            JobFamilyRecord::Cancel(family.cancel(&spec)),
        );
        let cancels = child(Ok::<_, FamilyReadError>(vec![cancel]));
        let stop = IoCall::child(CancelRunsOperation::new(family.family(), local, 5));
        assert_eq!(serve.next(cancels), Ok(Next::Call(stop)));

        let mut runs = CancelRunsOperation::new(family.family(), local, 5);
        assert!(is_child(&runs.first().unwrap()));
        let launch = family.launch(&spec, family.holder.public(), 0);
        let receipt = |execution| {
            let receipt = family.receipt(&launch, execution);
            family.sign(&family.target, JobFamilyRecord::Receipt(Box::new(receipt)))
        };
        let receipts = child(Ok::<_, FamilyReadError>(vec![receipt(1), receipt(2)]));
        let stops = LoadFamilyOperation::kind(family.family(), JobRecordKind::Stop);
        assert_eq!(runs.next(receipts), Ok(Next::Call(IoCall::child(stops))));
        let (first, second) = (JobId::from_bytes([31; 16]), JobId::from_bytes([32; 16]));
        let flag_first = IoCall::child(FlagRunOperation::new(first, local, 5));
        let unstopped = child(Ok::<_, FamilyReadError>(Vec::<JobRecordEnvelope>::new()));
        assert_eq!(runs.next(unstopped), Ok(Next::Call(flag_first)));

        let mut flag = FlagRunOperation::new(first, local, 5);
        flag.first().expect("the request starts");
        let lost = JobMutationError::Storage("job mutation exhausted conflict retries".into());
        let signal = flag.next(child(Err::<CancelRequestOutcome, _>(lost)));
        assert!(
            matches!(signal, Ok(Next::Call(IoCall::Effect(_)))),
            "{signal:?}"
        );
        let signalled = Event::Job(JobEvent::CancelRequested { signalled: false });
        let failed = flag.next(IoResult::Event(Box::new(signalled)));
        let failed = failed.expect_err("the failed write is passed on");
        let flag_second = IoCall::child(FlagRunOperation::new(second, local, 5));
        let next = runs.next(child(Err::<bool, _>(failed.clone())));
        assert_eq!(next, Ok(Next::Call(flag_second)));
        let wake = IoCall::Effect(Box::new(schedule_drain_effect()));
        let flagged = runs.next(child(Ok::<_, IoError>(true)));
        assert_eq!(flagged, Ok(Next::Call(wake)));
        let scheduled = TaskEvent::TimerScheduled {
            key: TaskKey::DrainJobQueue,
            after: Duration::ZERO,
        };
        let woken = runs.next(IoResult::Event(Box::new(Event::Task(scheduled))));
        assert_eq!(woken, Err(failed.clone()));

        let stopped = child(Err::<(), _>(failed));
        let unavailable = MetadataTransportMessage::ForwardedWriteUnavailable;
        assert_eq!(serve.next(stopped), Ok(Next::Done(unavailable)));
    }

    // A launch sent along with its receipt needs a scheduler that was a member at its clock; an
    // unreadable membership view decides nothing.
    #[test]
    fn checks_launch_scheduler() {
        let family = Family::new([19u8; 32]);
        let launch = family.launch(&family.spec(), family.holder.public(), 0);
        let receipt = family.receipt(&launch, 1);
        let frame = |key: &iroh::SecretKey, record| {
            JobRecordFrame::new(family.sign(key, record)).expect("bounded record")
        };
        let receipt = frame(&family.target, JobFamilyRecord::Receipt(Box::new(receipt)));
        let launch = frame(&family.holder, JobFamilyRecord::Launch(Box::new(launch)));
        let waiting = || {
            let mut serve =
                ServeRecordOperation::new(node(2), record_request(&family), serving(), 5);
            let publish = RecordRequest::Publish(Box::new(receipt.clone()), vec![launch.clone()]);
            serve.request = Some(publish);
            serve.step = ServeStep::Members;
            serve
        };
        let absent = child(Ok::<_, IoError>(Some(WriterView::default())));
        let unauthorized = MetadataTransportMessage::ForwardedJobRecord {
            result: Err(JobRecordRejection::Unauthorized),
        };
        assert_eq!(waiting().next(absent), Ok(Next::Done(unauthorized)));
        let unread = child(Ok::<Option<WriterView>, IoError>(None));
        let unavailable = MetadataTransportMessage::ForwardedWriteUnavailable;
        assert_eq!(waiting().next(unread), Ok(Next::Done(unavailable)));
    }

    // A stored record's named spec is read once before the answer, then the cancels follow.
    #[test]
    fn reads_bound_spec() {
        let family = Family::new([20u8; 32]);
        let spec = family.spec();
        let digest = spec.spec_digest;
        let mut serve = ServeRecordOperation::new(node(2), record_request(&family), serving(), 5);
        serve.accepted = Some(Box::new(Accepted {
            family: family.family(),
            admission: Admission::Authentic,
            rearms: false,
            paged: Vec::new(),
            bound: Some(Bound {
                spec: Some(digest),
                launch: None,
            }),
        }));
        let specs = LoadFamilyOperation::kind(family.family(), JobRecordKind::Spec);
        assert_eq!(serve.settle(), Ok(Next::Call(IoCall::child(specs))));
        let stored = family.sign(&family.holder, JobFamilyRecord::Spec(Box::new(spec)));
        let read = child(Ok::<_, FamilyReadError>(vec![stored]));
        assert!(is_child(&serve.next(read).unwrap()));
        assert_eq!(serve.step, ServeStep::Cancels);
    }

    fn launch_offer(family: &Family) -> LaunchFrame {
        let spec = family.spec();
        let launch = family.launch(&spec, family.holder.public(), 0);
        let envelope = family.sign(&family.holder, JobFamilyRecord::Launch(Box::new(launch)));
        LaunchFrame::new(envelope).expect("bounded launch")
    }

    fn launch_node() -> LaunchNode {
        LaunchNode {
            local: node(1),
            realm_id: crate::tests::records::REALM,
            now_ms: 5,
            execution_id: ulid::Ulid::from_bytes([1u8; 16]),
            limits: None,
            config_digest: None,
        }
    }

    // Without a network an offer stays undecided, and an outsider is declined.
    #[test]
    fn launch_offer_checked() {
        let family = Family::new([17u8; 32]);
        let mut offline = ServeLaunchOperation::new(node(2), launch_offer(&family), None);
        assert_eq!(
            offline.first().unwrap(),
            Next::Done(MetadataTransportMessage::ForwardedWriteUnavailable)
        );
        let node_view = Some(launch_node());
        let mut serve = ServeLaunchOperation::new(node(9), launch_offer(&family), node_view);
        assert!(is_child(&serve.first().unwrap()));
        let config = child(Ok::<_, GetConfigError>(family.config.clone()));
        assert_eq!(
            serve.next(config).unwrap(),
            Next::Done(MetadataTransportMessage::ForwardedLaunchOffer {
                result: Err(LaunchDecline::Unauthorized),
            })
        );
    }

    // An undecided admission answers unavailable so the scheduler can retry.
    #[test]
    fn undecided_launch_unavailable() {
        let family = Family::new([18u8; 32]);
        let mut serve = ServeLaunchOperation::new(
            family.holder.public(),
            launch_offer(&family),
            Some(launch_node()),
        );
        serve.admitting = true;
        let undecided = child(Err::<LaunchDecision, _>(LaunchUndecided));
        assert_eq!(
            serve.next(undecided).unwrap(),
            Next::Done(MetadataTransportMessage::ForwardedWriteUnavailable)
        );
    }

    #[test]
    fn error_rearms_family() {
        // An execution that ended in an infrastructure error decides nothing, so
        // learning it must schedule a witness round again.
        let family = Family::new([13u8; 32]);
        let spec = family.spec();
        let launch = family.launch(&spec, family.holder.public(), 0);
        let receipt = family.receipt(&launch, 1);
        let previous = receipt.digest().expect("receipt digest");
        let running = family.update(&receipt, 0, previous, PhysicalExecutionState::Running, None);
        let errored = family.update(&receipt, 1, previous, PhysicalExecutionState::Error, None);

        assert!(rearms_witness(&family.sign(
            &family.target,
            JobFamilyRecord::Update(Box::new(errored))
        )));
        assert!(!rearms_witness(&family.sign(
            &family.target,
            JobFamilyRecord::Update(Box::new(running))
        )));
        assert!(rearms_witness(&family.sign(
            &family.holder,
            JobFamilyRecord::Claim(family.claim(&spec))
        )));
    }
}
