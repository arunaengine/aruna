//! Exports one metadata document wherever it is held: here, at its holders, or from this
//! device's replica while the realm is out of reach.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, EffectGroup, GroupForm, NetEffect};
use aruna_core::events::{Event, GroupEvent, GroupResult};
use aruna_core::id::NodeId;
use aruna_core::metadata::{AuthToken, MaterializationState, MetadataEffect, MetadataEvent};
use aruna_core::operation::{Operation, boxed_suboperation};
use aruna_core::placement::read_holder_sets;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;

use super::super::holder_reads::{
    AuthFailure, READ_FANOUT_LIMIT, READ_PEER_TIMEOUT, ReadDecision, avoid_holders_call,
    device_raw_revision, peer_transport_fault, reduce_holder_reads,
};
use super::super::read::METADATA_READ_DEADLINE;
use crate::device::replica::{ReplicaRecord, read_answer as replica_answer, replica_read};
use crate::device::replica_store::read_replica;
use crate::metadata::api::MetadataApiError;
use crate::metadata::api::export::ExportOperation;
use crate::metadata::api::export_types::{
    ENTRY_ROOM, ExportMetadataRequest, PAGE_DEFAULT, PAGE_MAX,
};
use crate::metadata::api::readable::RecordReadableOperation;
use crate::metadata::create_document::resolve_metadata_id;
use crate::metadata::deletion_guard::metadata_call;
use crate::metadata::device::selection::keep_read;
use crate::metadata::forward::write::read_error;
use aruna_core::metadata::api::{ExportMetadataResult, MetadataRawView, RoCrateExportView};
use aruna_core::metadata::protocol::{
    MetadataReadError, MetadataTransportMessage, encode_message, metadata_request,
};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::forward::fetch::read_answer;
use aruna_ops_identity::realm::mutate_placement::node_kind;
use aruna_ops_identity::realm::peer_trust::is_sync_eligible;

type ExportTurn = Result<Next<ExportMetadataResult>, MetadataApiError>;

/// Exports one document directly when this node is the sole holder, or on all holders at once
/// under one deadline so denials and deletions are never overridden by a lagging replica. A
/// device answers from its pinned replica while the realm is out of reach.
#[derive(Debug, PartialEq)]
pub struct RoutedExportOperation {
    local_node: Option<NodeId>,
    realm_id: RealmId,
    request: ExportMetadataRequest,
    forward_token: Option<AuthToken>,
    metadata_bytes: u64,
    now_ms: u64,
    stage: RoutedStage,
    config: Option<RealmConfigDocument>,
    replica: Option<ReplicaRecord>,
    holders: Vec<NodeId>,
    /// The export that answers once this device kept its document.
    kept: Option<ExportMetadataResult>,
}

#[derive(Debug, PartialEq)]
enum ExportOutcome {
    Found(ExportMetadataResult),
    /// At least one holder answered NotFound without full agreement; fail closed without
    /// falling back to an unselected device replica.
    Conflict,
    Error(MetadataApiError),
}

#[derive(Debug, PartialEq)]
enum RoutedStage {
    Local,
    Config,
    Replica,
    SoleLocal,
    Holders,
    Avoid(Box<ExportOutcome>),
    Kept,
    Device,
}

impl Operation for RoutedExportOperation {
    type Output = ExportMetadataResult;
    type Error = MetadataApiError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> ExportTurn {
        if self.local_node.is_none() {
            self.stage = RoutedStage::Local;
            return Ok(Next::Call(self.within()));
        }
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(
            self.realm_id,
        ))))
    }

    fn next(&mut self, result: IoResult) -> ExportTurn {
        match std::mem::replace(&mut self.stage, RoutedStage::Config) {
            RoutedStage::Local => Ok(Next::Done(
                result.child::<ExportMetadataResult, MetadataApiError>()??,
            )),
            RoutedStage::Config => self.config_read(result),
            RoutedStage::Replica => self.replica_read(result),
            RoutedStage::SoleLocal => self.sole_local_answered(result),
            RoutedStage::Holders => {
                let IoResult::Group(GroupEvent::Finished { results }) = result else {
                    return Err(MetadataApiError::ServiceUnavailable);
                };
                self.collect(results)
            }
            RoutedStage::Avoid(outcome) => self.finish_routed(*outcome),
            // Keeping is best effort: a full cache or a failed write never fails the export.
            RoutedStage::Kept => (self.kept.take())
                .map(Next::Done)
                .ok_or(MetadataApiError::ServiceUnavailable),
            RoutedStage::Device => {
                let export = result.child::<ExportMetadataResult, MetadataApiError>()??;
                ensure_export_limit(&export, self.metadata_bytes)?;
                Ok(Next::Done(export))
            }
        }
    }
}

impl RoutedExportOperation {
    /// `local_node` is this node on the network; without one the node exports its own copy.
    pub fn new(
        local_node: Option<NodeId>,
        realm_id: RealmId,
        request: ExportMetadataRequest,
        forward_token: Option<AuthToken>,
        metadata_bytes: u64,
    ) -> Self {
        Self {
            local_node,
            realm_id,
            request,
            forward_token,
            metadata_bytes,
            now_ms: 0,
            stage: RoutedStage::Config,
            config: None,
            replica: None,
            holders: Vec::new(),
            kept: None,
        }
    }

    fn export_within(&self) -> ExportWithinOperation {
        ExportWithinOperation::new(self.realm_id, self.request.clone(), self.metadata_bytes)
    }

    fn within(&self) -> IoCall {
        IoCall::child(self.export_within())
    }

    fn config_read(&mut self, result: IoResult) -> ExportTurn {
        let config = result
            .child::<RealmConfigDocument, GetConfigError>()?
            .map_err(|_| MetadataApiError::ServiceUnavailable)?;
        let device = self
            .local_node
            .is_some_and(|node| !is_sync_eligible(&config, node));
        self.config = Some(config);
        if !device {
            return self.route();
        }
        self.stage = RoutedStage::Replica;
        let read = replica_read(self.request.document_id);
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::Storage(read)))))
    }

    /// Like a read, an unselected replica answers only while the realm is out of reach.
    fn replica_read(&mut self, result: IoResult) -> ExportTurn {
        let replica = replica_answer(&result.event()?).filter(ReplicaRecord::serves_reads);
        let pinned = replica
            .as_ref()
            .is_some_and(|replica| replica.selected || replica.pending_edits > 0);
        self.replica = replica;
        if pinned {
            return self.fall_back(MetadataApiError::ServiceUnavailable);
        }
        self.route()
    }

    fn route(&mut self) -> ExportTurn {
        let config = self
            .config
            .as_ref()
            .ok_or(MetadataApiError::ServiceUnavailable)?;
        let placement = resolve_metadata_id(config, self.realm_id, None, self.request.document_id)
            .map_err(|_| MetadataApiError::ServiceUnavailable)?;
        let holders =
            read_holder_sets(config, &placement).map_err(MetadataApiError::PlacementUnavailable)?;
        if holders.len() == 1 && Some(holders[0]) == self.local_node {
            self.stage = RoutedStage::SoleLocal;
            return Ok(Next::Call(self.within()));
        }
        let config_digest = config
            .digest()
            .map_err(|_| MetadataApiError::ServiceUnavailable)?;
        let message = MetadataTransportMessage::ForwardExportDocument {
            auth_token: self.forward_token.clone(),
            config_digest,
            document_id: self.request.document_id,
            view: self.request.view,
            metadata_bytes: self.metadata_bytes,
            limit: self.request.limit,
            offset: self.request.offset,
            after: self.request.after.clone(),
        };
        let frame = encode_message(&message).map_err(MetadataApiError::Internal)?;
        let members = holders
            .iter()
            .map(|holder| match Some(*holder) == self.local_node {
                true => Effect::SubOperation(boxed_suboperation(self.export_within(), |result| {
                    Event::Child(ChildOutcome::new(result))
                })),
                false => Effect::Net(NetEffect::MetadataRequest(Box::new(metadata_request(
                    *holder,
                    frame.clone(),
                    READ_PEER_TIMEOUT,
                )))),
            })
            .collect();
        self.holders = holders;
        self.stage = RoutedStage::Holders;
        Ok(Next::Call(IoCall::Group(EffectGroup {
            members,
            limit: READ_FANOUT_LIMIT,
            form: GroupForm::All {
                deadline: Some(METADATA_READ_DEADLINE),
            },
        })))
    }

    fn sole_local_answered(&mut self, result: IoResult) -> ExportTurn {
        match result.child::<ExportMetadataResult, MetadataApiError>()? {
            Ok(export) => self.found(export),
            Err(
                error @ (MetadataApiError::Unauthorized
                | MetadataApiError::Forbidden
                | MetadataApiError::NotFound
                | MetadataApiError::TooLarge),
            ) => Err(error),
            Err(_) => self.fall_back(MetadataApiError::ServiceUnavailable),
        }
    }

    fn holder_export(
        &self,
        holder: NodeId,
        member: GroupResult,
    ) -> Result<ExportMetadataResult, MetadataReadError> {
        match (Some(holder) == self.local_node, member) {
            (true, GroupResult::Done(event)) => match *event {
                Event::Child(outcome) => outcome
                    .take::<ExportMetadataResult, MetadataApiError>()
                    .ok_or(MetadataReadError::Unavailable)?
                    .map_err(read_error),
                _ => Err(MetadataReadError::Unavailable),
            },
            (true, _) => Err(MetadataReadError::Unavailable),
            (false, member) => match read_answer(holder, Some(member)) {
                Ok(MetadataTransportMessage::ExportAnswer { result }) => {
                    result.and_then(|export| self.asked(*export))
                }
                _ => Err(MetadataReadError::Unavailable),
            },
        }
    }

    /// A holder's answer counts only as the asked view of the asked document and its graph.
    fn asked(
        &self,
        export: ExportMetadataResult,
    ) -> Result<ExportMetadataResult, MetadataReadError> {
        let (record, view) = match &export {
            ExportMetadataResult::Full { record, .. } => (record, RoCrateExportView::Full),
            ExportMetadataResult::Summary { record, .. } => (record, RoCrateExportView::Summary),
            ExportMetadataResult::Page { record, .. } => (record, RoCrateExportView::Page),
            ExportMetadataResult::Raw { record, .. } => (record, RoCrateExportView::Raw),
        };
        let asked = view == self.request.view
            && record.realm_id == self.realm_id
            && record.document_id == self.request.document_id
            && record.graph_iri == MetadataRegistryRecord::graph_iri_for(record.document_id);
        match asked {
            true => Ok(export),
            false => Err(MetadataReadError::Unavailable),
        }
    }

    fn collect(&mut self, results: Vec<GroupResult>) -> ExportTurn {
        let holder_count = self.holders.len();
        let mut not_found = 0usize;
        let mut success = None;
        let mut auth_error = None;
        let (mut unavailable, mut too_large) = (false, false);
        let mut faulted = Vec::new();
        let mut results = results.into_iter();
        for holder in std::mem::take(&mut self.holders) {
            let member = results.next().unwrap_or(GroupResult::Unfinished);
            if Some(holder) != self.local_node && peer_transport_fault(&member) {
                faulted.push(holder);
            }
            unavailable |= matches!(member, GroupResult::Unfinished);
            match self.holder_export(holder, member) {
                Ok(export) => {
                    success.get_or_insert(export);
                }
                Err(error @ (MetadataReadError::Unauthorized | MetadataReadError::Forbidden)) => {
                    auth_error.get_or_insert(error);
                }
                Err(MetadataReadError::NotFound) => not_found += 1,
                Err(MetadataReadError::Unavailable | MetadataReadError::Refused) => {
                    unavailable = true
                }
                Err(MetadataReadError::TooLarge) => too_large = true,
            }
        }
        let conflict = success.is_some() && not_found > 0;
        let all_not_found = holder_count > 0 && not_found == holder_count;
        let outcome = match reduce_holder_reads(
            success,
            auth_error,
            all_not_found,
            conflict,
            unavailable,
            AuthFailure::Fatal,
        ) {
            ReadDecision::Success(export) => ExportOutcome::Found(export),
            ReadDecision::NotFound => ExportOutcome::Error(MetadataApiError::NotFound),
            ReadDecision::Auth(MetadataReadError::Unauthorized) => {
                ExportOutcome::Error(MetadataApiError::Unauthorized)
            }
            ReadDecision::Auth(MetadataReadError::Forbidden) => {
                ExportOutcome::Error(MetadataApiError::Forbidden)
            }
            ReadDecision::Unavailable if conflict || not_found > 0 => ExportOutcome::Conflict,
            // Without a holder that kept silent: another one may allow a larger export.
            ReadDecision::Unavailable if too_large && !unavailable => {
                ExportOutcome::Error(MetadataApiError::TooLarge)
            }
            ReadDecision::Auth(_) | ReadDecision::Unavailable => {
                ExportOutcome::Error(MetadataApiError::ServiceUnavailable)
            }
        };
        if !faulted.is_empty() {
            self.stage = RoutedStage::Avoid(Box::new(outcome));
            return Ok(Next::Call(avoid_holders_call(faulted, self.now_ms)));
        }
        self.finish_routed(outcome)
    }

    fn finish_routed(&mut self, outcome: ExportOutcome) -> ExportTurn {
        match outcome {
            ExportOutcome::Found(export) => self.found(export),
            ExportOutcome::Conflict => Err(MetadataApiError::ServiceUnavailable),
            ExportOutcome::Error(error) => self.fall_back(error),
        }
    }

    /// The owner's own online export is kept on this device before it answers, like a read.
    fn found(&mut self, export: ExportMetadataResult) -> ExportTurn {
        let config = (self.config.as_ref()).ok_or(MetadataApiError::ServiceUnavailable)?;
        if !owner_reads(config, self.local_node, self.request.auth.as_ref()) {
            return Ok(Next::Done(export));
        }
        let (ExportMetadataResult::Full { record, .. }
        | ExportMetadataResult::Summary { record, .. }
        | ExportMetadataResult::Page { record, .. }
        | ExportMetadataResult::Raw { record, .. }) = &export;
        let ids = self.local_node.map(|node| (node, self.realm_id));
        let keep = keep_read(ids, record);
        self.kept = Some(export);
        self.stage = RoutedStage::Kept;
        Ok(Next::Call(IoCall::child(keep)))
    }

    /// An unavailable realm leaves this device's replica to answer.
    fn fall_back(&mut self, error: MetadataApiError) -> ExportTurn {
        match (error, self.replica.take()) {
            (MetadataApiError::ServiceUnavailable, Some(replica)) => {
                self.stage = RoutedStage::Device;
                let export = DeviceExportOperation::new(replica, self.request.clone());
                Ok(Next::Call(IoCall::child(export)))
            }
            (error, _) => Err(error),
        }
    }
}

/// Exports one document from this node's own copy and halves a page until it fits the byte
/// bound; a page of one entity that is still too large is refused.
#[derive(Debug, PartialEq)]
pub struct ExportWithinOperation {
    realm_id: RealmId,
    request: ExportMetadataRequest,
    metadata_bytes: u64,
}

impl Operation for ExportWithinOperation {
    type Output = ExportMetadataResult;
    type Error = MetadataApiError;

    fn first(&mut self) -> ExportTurn {
        Ok(Next::Call(self.export()))
    }

    fn next(&mut self, result: IoResult) -> ExportTurn {
        let export = result.child::<ExportMetadataResult, MetadataApiError>()??;
        let over = ensure_export_limit(&export, self.metadata_bytes);
        let page = matches!(export, ExportMetadataResult::Page { .. });
        let limit = self
            .request
            .limit
            .unwrap_or(PAGE_DEFAULT)
            .clamp(1, PAGE_MAX);
        match over {
            Ok(()) => Ok(Next::Done(export)),
            Err(_) if page && limit > 1 => {
                self.request.limit = Some(limit / 2);
                Ok(Next::Call(self.export()))
            }
            Err(error) => Err(error),
        }
    }
}

impl ExportWithinOperation {
    pub fn new(realm_id: RealmId, request: ExportMetadataRequest, metadata_bytes: u64) -> Self {
        Self {
            realm_id,
            request,
            metadata_bytes,
        }
    }

    fn export(&self) -> IoCall {
        IoCall::child(ExportOperation::new(self.realm_id, self.request.clone()).routed())
    }
}

/// Exports one document from this device's replica. The displayed render is what the device
/// holds, and the graph views come from the local graph the replica installed. While edits wait
/// for the realm, or a stop kept the render behind, the graph is read for every view.
#[derive(Debug, PartialEq)]
pub struct DeviceExportOperation {
    replica: ReplicaRecord,
    request: ExportMetadataRequest,
    step: DeviceStep,
}

/// What the pending call of a device export answers.
#[derive(Debug, PartialEq)]
enum DeviceStep {
    Readable,
    Graph,
    /// The replica again, for this answer of the graph.
    Current(Box<MetadataEvent>),
}

impl Operation for DeviceExportOperation {
    type Output = ExportMetadataResult;
    type Error = MetadataApiError;

    fn first(&mut self) -> ExportTurn {
        let record = self.record()?;
        let readable =
            RecordReadableOperation::new(record.realm_id, self.request.auth.clone(), record);
        Ok(Next::Call(IoCall::child(readable)))
    }

    fn next(&mut self, result: IoResult) -> ExportTurn {
        match std::mem::replace(&mut self.step, DeviceStep::Readable) {
            DeviceStep::Readable => {
                result.child::<(), MetadataApiError>()??;
                self.graph_view()
            }
            DeviceStep::Graph => {
                let Event::Metadata(answer) = result.event()? else {
                    return Err(MetadataApiError::ServiceUnavailable);
                };
                self.step = DeviceStep::Current(Box::new(answer));
                let current = read_replica(self.replica.document_id);
                Ok(Next::Call(IoCall::child(current)))
            }
            DeviceStep::Current(answer) => {
                let current = result.child::<Option<ReplicaRecord>, IoError>()??;
                let current = current.ok_or(MetadataApiError::ServiceUnavailable)?;
                if current == self.replica {
                    return self.exported(*answer);
                }
                // The graph may already be the one of the newer record, which has its own readers.
                self.replica = current;
                self.first()
            }
        }
    }
}

impl DeviceExportOperation {
    pub fn new(replica: ReplicaRecord, request: ExportMetadataRequest) -> Self {
        Self {
            replica,
            request,
            step: DeviceStep::Readable,
        }
    }

    fn exported(&mut self, answer: MetadataEvent) -> ExportTurn {
        let record = self.record()?;
        match answer {
            MetadataEvent::RoCrateExportResult { jsonld, .. } => {
                Ok(Next::Done(match self.request.view {
                    RoCrateExportView::Full => ExportMetadataResult::Full { jsonld, record },
                    _ => {
                        let canonical = craqle::canonicalize_jsonld(&jsonld).ok();
                        self.replica.dataset_digest = canonical.map(|canonical| canonical.digest);
                        self.replica.displayed_jsonld = jsonld;
                        self.raw(record)
                    }
                }))
            }
            MetadataEvent::RoCrateSummaryResult { jsonld, .. } => {
                Ok(Next::Done(ExportMetadataResult::Summary { jsonld, record }))
            }
            MetadataEvent::RoCratePageResult { page, .. } => {
                Ok(Next::Done(ExportMetadataResult::Page {
                    page: *page,
                    record,
                }))
            }
            _ => Err(MetadataApiError::ServiceUnavailable),
        }
    }

    fn record(
        &self,
    ) -> Result<
        aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord,
        MetadataApiError,
    > {
        (self.replica.record.as_deref().cloned()).ok_or(MetadataApiError::ServiceUnavailable)
    }

    fn graph_view(&mut self) -> ExportTurn {
        let record = self.record()?;
        let graph_iri = record.graph_iri.clone();
        // A copy from before may hold an older text beside its findings, so its graph is read.
        let current = self.replica.pending_edits == 0
            && !self.replica.render_behind
            && self.replica.findings == 0;
        let effect = match self.request.view {
            RoCrateExportView::Full if current => {
                return Ok(Next::Done(ExportMetadataResult::Full {
                    jsonld: self.replica.displayed_jsonld.clone(),
                    record,
                }));
            }
            RoCrateExportView::Raw if current => return Ok(Next::Done(self.raw(record))),
            RoCrateExportView::Full | RoCrateExportView::Raw => {
                MetadataEffect::ExportRoCrate { graph_iri }
            }
            RoCrateExportView::Summary => MetadataEffect::ExportRoCrateSummary { graph_iri },
            RoCrateExportView::Page => MetadataEffect::ExportRoCratePage {
                graph_iri,
                limit: self.request.limit.unwrap_or(100).clamp(1, 1_000),
                offset: self.request.offset,
                after: self.request.after.clone(),
            },
        };
        self.step = DeviceStep::Graph;
        Ok(Next::Call(metadata_call(effect)))
    }

    fn raw(
        &self,
        record: aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord,
    ) -> ExportMetadataResult {
        // The findings are those of the holder's text, which own changes are not in yet.
        let checked =
            self.replica.pending_edits == 0 && self.replica.local_clock == self.replica.realm_clock;
        let findings = if checked { self.replica.findings } else { 0 };
        ExportMetadataResult::Raw {
            raw: MetadataRawView {
                revision: device_raw_revision(
                    &self.replica.displayed_jsonld,
                    self.replica.dataset_digest,
                    findings,
                    record.last_event_id,
                ),
                projection_state: MaterializationState::Materialized,
                projected_event_id: Some(record.last_event_id),
            },
            dataset_digest: self.replica.dataset_digest,
            record,
        }
    }
}

/// Refuses an export larger than `metadata_bytes`.
pub fn ensure_export_limit(
    export: &ExportMetadataResult,
    metadata_bytes: u64,
) -> Result<(), MetadataApiError> {
    let length = match export {
        ExportMetadataResult::Full { jsonld, .. }
        | ExportMetadataResult::Summary { jsonld, .. } => jsonld.len(),
        // A page is read with its cursor, and a reader adds a few bytes around each entity.
        ExportMetadataResult::Page { page, .. } => {
            let cursor = page.next_cursor.as_ref().map_or(0, String::len);
            page.jsonld.len() + cursor + ENTRY_ROOM * page.returned_data_entities
        }
        ExportMetadataResult::Raw { raw, .. } => raw.revision.jsonld.len(),
    };
    if u64::try_from(length).unwrap_or(u64::MAX) > metadata_bytes {
        return Err(MetadataApiError::TooLarge);
    }
    Ok(())
}

/// Whether a read fills this device's cache: only the owner's own unrestricted read does.
pub fn owner_reads(
    config: &RealmConfigDocument,
    local_node: Option<NodeId>,
    auth: Option<&AuthContext>,
) -> bool {
    let owner = local_node
        .and_then(|node| node_kind(config, node))
        .and_then(|kind| kind.owner());
    auth.is_some_and(|auth| {
        Some(auth.user_id) == owner && auth.path_restrictions.is_none() && !auth.federated()
    })
}

#[cfg(test)]
#[path = "export_tests.rs"]
mod call_tests;
