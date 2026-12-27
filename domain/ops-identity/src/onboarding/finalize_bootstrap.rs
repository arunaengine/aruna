//! Finishes a node join: claims the secret, adds the node to the realm, issues a sync ticket.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::effects::{Effect, NetEffect};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, NetEvent, TopicPeerError};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::onboarding::{
    OnboardingMode, OnboardingSecretError, OnboardingSecretRecord, OnboardingTicket,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::placement::{holds_placement, target_placement_ref};
use aruna_core::rows::{outside_answer, outside_call};
use aruna_core::structs::execution::notification::ResourceEvent;
use aruna_core::structs::execution::notification_watch::{
    dirty_marker_write, schedule_publish_effect,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{
    METADATA_REPLICATION_FACTOR, RealmAuthorizationDocument, RealmConfigDocument, RealmId,
    RealmNodeKind,
};
use aruna_core::structs::placement::record::{
    NodePlacementEntry, PlacementRef, normalize_placement_input,
};
use aruna_core::structs::storage::node_info::reserved_label;
use aruna_core::user::id::UserId;
use ed25519_dalek::SigningKey;
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

use crate::document_repository::{GetConfigError, GetConfigOperation};
use crate::onboarding::consume_secret::{
    ConsumeSecretError, ConsumeSecretInput, ConsumeSecretOperation, ConsumeSecretOutput,
};
use crate::onboarding::issue_ticket::{
    IssueSyncError, IssueSyncInput, IssueSyncOperation, TICKET_TTL_SECS,
};
use crate::onboarding::reserve_secret::{
    ReserveSecretError, ReserveSecretInput, ReserveSecretOperation,
};
use crate::placement::expand_placement::{
    EnsureActivatedOperation, ExpandPlacementOperation, mutate_call,
};
use crate::placement::process_placements::{
    PlacementReconcileOutcome, ReconcilePlacementsOperation,
};
use crate::realm::ensure_config::{EnsureConfigError, EnsureConfigOperation, EnsureConfigParams};
use crate::realm::mutate_placement::{
    MutatePlacementError, RealmPlacementMutation, ensure_subject,
};
use crate::realm::read_authorization::{ReadAuthorizationError, ReadAuthorizationOperation};
use crate::sync::notification_outbox::{
    EmitNotificationsError, EmitNotificationsInput, EmitNotificationsOperation,
};
use aruna_core::notification_routing::{RoutingContext, route_resource_event};

const RESERVATION_TTL_SECS: u64 = 300;
const NODE_UPDATE_RETRIES: usize = 5;

type FinalizeTurn = Result<Next<BootstrapFinalizeOutput>, BootstrapFinalizeError>;

#[derive(Clone, Debug, PartialEq)]
pub struct BootstrapFinalizeInput {
    pub enrollment_id: Ulid,
    pub secret_hash: String,
    pub node_id: NodeId,
    pub realm_id: RealmId,
    pub local_node_id: NodeId,
    pub realm_signing_key: SigningKey,
    pub now: u64,
    /// Joiner's placement location (`None` ⇒ realm default).
    pub node_location: Option<String>,
    /// Joiner's placement weight (`None` ⇒ default weight).
    pub node_weight: Option<u32>,
    /// Joiner's placement labels. Payload-sourced, so derived labels are
    /// rejected here (bypasses the config-parse rejection).
    pub node_labels: std::collections::BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BootstrapFinalizeOutput {
    pub mode: OnboardingMode,
    pub onboarding_sync_ticket: String,
}

#[derive(Debug, Error, PartialEq)]
pub enum BootstrapFinalizeError {
    #[error(transparent)]
    Reserve(#[from] ReserveSecretError),
    #[error(transparent)]
    EnsureRealmConfig(#[from] EnsureConfigError),
    #[error(transparent)]
    SetNodePlacement(#[from] MutatePlacementError),
    #[error(transparent)]
    GetRealmConfig(#[from] GetConfigError),
    #[error(transparent)]
    IssueTicket(#[from] IssueSyncError),
    #[error(transparent)]
    Consume(#[from] ConsumeSecretError),
    #[error(transparent)]
    OnboardingSecret(#[from] OnboardingSecretError),
    #[error("net handle unavailable")]
    NetHandleUnavailable,
    #[error("document sync peer admission failed: {0}")]
    PeerAdmission(String),
    #[error("placement labels must not set the derived label `{0}`")]
    ReservedNodeLabel(String),
    #[error("the node cannot join with these labels: {0}")]
    InvalidNodeLabels(String),
    #[error("placement location must be at most 64 characters")]
    LongNodeLocation,
    #[error("ticketed user {0} has no placement")]
    UserPlacementUnavailable(UserId),
    #[error("onboarding step failed: {0}")]
    Step(String),
}

impl From<IoError> for BootstrapFinalizeError {
    fn from(error: IoError) -> Self {
        Self::Step(error.to_string())
    }
}

/// Finishes a join: reserves the secret, registers the node, starts placement expansion,
/// issues the sync ticket, admits the joiner to its topics, and consumes the secret last.
#[derive(Debug, PartialEq)]
pub struct FinalizeBootstrapOperation {
    input: BootstrapFinalizeInput,
    stage: FinalizeStage,
    entry: Option<NodePlacementEntry>,
    mode: Option<OnboardingMode>,
    ticket: Option<OnboardingTicket>,
    encoded_ticket: Option<String>,
    now_ms: u64,
    ids: IdMint,
}

#[derive(Debug, PartialEq)]
enum FinalizeStage {
    Reserve,
    Activate,
    Node { attempts: usize },
    Interest,
    Publish,
    Joiner,
    Expand,
    Reconcile,
    Issue,
    Topics,
    Ensure(Vec<::irokle::TopicId>),
    Allow,
    Consume,
    Notify,
}

impl Operation for FinalizeBootstrapOperation {
    type Output = BootstrapFinalizeOutput;
    type Error = BootstrapFinalizeError;

    /// Only a new marker that asks for a rebuild is written here.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> FinalizeTurn {
        self.entry = Some(build_joiner_entry(&self.input)?);
        let input = &self.input;
        Ok(Next::Call(IoCall::child(ReserveSecretOperation::new(
            ReserveSecretInput {
                enrollment_id: input.enrollment_id,
                secret_hash: input.secret_hash.clone(),
                node_id: input.node_id.to_string(),
                now: input.now,
                reservation_expires_at: input.now.saturating_add(RESERVATION_TTL_SECS),
                finalizing: true,
                realm_id: input.realm_id,
            },
        ))))
    }

    fn next(&mut self, result: IoResult) -> FinalizeTurn {
        match std::mem::replace(&mut self.stage, FinalizeStage::Notify) {
            FinalizeStage::Reserve => {
                let reserved = result.child::<OnboardingSecretRecord, ReserveSecretError>()??;
                self.mode = Some(reserved.mode);
                // Close activation before registering the joiner so the transition below
                // moves buckets.
                self.stage = FinalizeStage::Activate;
                let activate = EnsureActivatedOperation::new(&realm_actor(&self.input));
                Ok(Next::Call(IoCall::child(activate)))
            }
            FinalizeStage::Activate => {
                result.child::<RealmConfigDocument, MutatePlacementError>()??;
                self.ensure_node(1)
            }
            FinalizeStage::Node { attempts } => {
                match result.child::<RealmConfigDocument, EnsureConfigError>()? {
                    Ok(_) => {
                        self.stage = FinalizeStage::Interest;
                        let generation = self.ids.mint(self.now_ms);
                        let marker = dirty_marker_write(self.input.realm_id, generation);
                        Ok(Next::Call(outside_call(IoCall::Write(vec![marker]))))
                    }
                    Err(EnsureConfigError::StorageError(StorageError::TransactionConflict))
                        if attempts < NODE_UPDATE_RETRIES =>
                    {
                        self.ensure_node(attempts + 1)
                    }
                    Err(error) => Err(error.into()),
                }
            }
            FinalizeStage::Interest => {
                if let Err(error) = outside_answer(result).and_then(IoResult::done) {
                    warn!(%error, "Failed to rebuild watch placement after onboarding realm change");
                    return self.set_joiner();
                }
                self.stage = FinalizeStage::Publish;
                Ok(Next::Call(IoCall::from(schedule_publish_effect())))
            }
            // The stored marker is published on the next arming, so a missed one only warns.
            FinalizeStage::Publish => {
                if let Err(error) = result.event() {
                    warn!(%error, "Watch interest publish not armed after onboarding");
                }
                self.set_joiner()
            }
            FinalizeStage::Joiner => {
                result.child::<RealmConfigDocument, MutatePlacementError>()??;
                self.stage = FinalizeStage::Expand;
                let expand = ExpandPlacementOperation::new(&realm_actor(&self.input));
                Ok(Next::Call(IoCall::child(expand)))
            }
            FinalizeStage::Expand => {
                result.child::<Vec<Ulid>, MutatePlacementError>()??;
                // Expansion arms placement timers, keeping transition steps outside bootstrap.
                // Only topic membership is reconciled inline.
                self.stage = FinalizeStage::Reconcile;
                let input = &self.input;
                let reconcile =
                    ReconcilePlacementsOperation::new(input.realm_id, input.local_node_id, false);
                Ok(Next::Call(IoCall::child(reconcile)))
            }
            FinalizeStage::Reconcile => {
                result.child::<PlacementReconcileOutcome, IoError>()??;
                self.issue()
            }
            FinalizeStage::Issue => {
                let ticket = result.child::<OnboardingTicket, IssueSyncError>()??;
                self.admit(ticket)
            }
            FinalizeStage::Topics => {
                let topics = result.child::<OnboardingSyncTopics, BootstrapFinalizeError>()??;
                self.ensure_topics(topics)
            }
            FinalizeStage::Ensure(topics) => {
                topic_peers_done(result)?;
                self.stage = FinalizeStage::Allow;
                let effect = NetEffect::AllowTopicPeers {
                    topics,
                    peers: vec![self.input.node_id],
                };
                Ok(Next::Call(IoCall::Effect(Box::new(Effect::Net(effect)))))
            }
            FinalizeStage::Allow => {
                topic_peers_done(result)?;
                self.consume()
            }
            FinalizeStage::Consume => {
                let consumed = result.child::<ConsumeSecretOutput, ConsumeSecretError>()??;
                if !consumed.consumed_now {
                    return self.output();
                }
                self.stage = FinalizeStage::Notify;
                let notice = OnboardedNoticeOperation::new(self.input.realm_id, self.input.node_id);
                Ok(Next::Call(IoCall::child(notice)))
            }
            FinalizeStage::Notify => {
                if let Err(error) = result.child::<(), IoError>()? {
                    warn!(%error, "Failed to emit onboarding notifications");
                }
                self.output()
            }
        }
    }
}

impl FinalizeBootstrapOperation {
    pub fn new(input: BootstrapFinalizeInput) -> Self {
        Self {
            input,
            stage: FinalizeStage::Reserve,
            entry: None,
            mode: None,
            ticket: None,
            encoded_ticket: None,
            now_ms: 0,
            ids: IdMint::default(),
        }
    }

    fn mode(&self) -> Result<OnboardingMode, BootstrapFinalizeError> {
        self.mode
            .ok_or_else(|| BootstrapFinalizeError::Step("no reservation".into()))
    }

    fn ensure_node(&mut self, attempts: usize) -> FinalizeTurn {
        self.stage = FinalizeStage::Node { attempts };
        let input = &self.input;
        Ok(Next::Call(IoCall::child(EnsureConfigOperation::new(
            EnsureConfigParams {
                actor: realm_actor(input),
                target_node_id: input.node_id,
                target_node_kind: onboarding_node_kind(self.mode()?),
                metadata_replication_factor: METADATA_REPLICATION_FACTOR,
                realm_description: String::new(),
                create_if_missing: false,
                reject_kind_mismatch: true,
            },
        ))))
    }

    fn set_joiner(&mut self) -> FinalizeTurn {
        let entry = (self.entry.take())
            .ok_or_else(|| BootstrapFinalizeError::Step("no placement entry".into()))?;
        self.stage = FinalizeStage::Joiner;
        let place = RealmPlacementMutation::PlaceJoiner(entry);
        Ok(Next::Call(mutate_call(&realm_actor(&self.input), place)))
    }

    fn issue(&mut self) -> FinalizeTurn {
        self.stage = FinalizeStage::Issue;
        let input = &self.input;
        Ok(Next::Call(IoCall::child(IssueSyncOperation::new(
            IssueSyncInput {
                realm_signing_key: input.realm_signing_key.clone(),
                realm_id: input.realm_id,
                node_id: input.node_id,
                issuer_node_id: input.local_node_id,
                now: input.now,
                ttl_secs: TICKET_TTL_SECS,
            },
        ))))
    }

    /// A device carries no sync responsibility, so enrolling one must not add it
    /// to any topic every realm node then dials for the rest of its life.
    fn admit(&mut self, ticket: OnboardingTicket) -> FinalizeTurn {
        let topics = SyncTopicsOperation::new(self.input.realm_id, self.input.node_id, &ticket);
        self.ticket = Some(ticket);
        if !onboarding_node_kind(self.mode()?).is_sync_eligible() {
            return self.consume();
        }
        self.stage = FinalizeStage::Topics;
        Ok(Next::Call(IoCall::child(topics)))
    }

    /// The issuer may create shared topics. Only rank-zero holders create shard geneses,
    /// so the joiner becomes a shard member without minting.
    fn ensure_topics(&mut self, topics: OnboardingSyncTopics) -> FinalizeTurn {
        let mut all_topics = topics.shared.clone();
        all_topics.extend(topics.shard);
        self.stage = FinalizeStage::Ensure(all_topics);
        let effect = NetEffect::EnsureTopics {
            topics: topics.shared,
            peers: vec![self.input.node_id],
        };
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::Net(effect)))))
    }

    /// Signs the ticket anew, as the steps since its documents were read can outlast its lifetime.
    fn consume(&mut self) -> FinalizeTurn {
        let ticket =
            (self.ticket.take()).ok_or_else(|| BootstrapFinalizeError::Step("no ticket".into()))?;
        let input = &self.input;
        let now = input.now.max(self.now_ms / 1_000);
        let ticket = OnboardingTicket::issue_with_deletions(
            &input.realm_signing_key,
            &input.realm_id,
            input.node_id,
            now.saturating_add(TICKET_TTL_SECS),
            ticket.payload.documents,
            ticket.payload.group_deletions,
        )?;
        self.encoded_ticket = Some(ticket.encode()?);
        self.stage = FinalizeStage::Consume;
        Ok(Next::Call(IoCall::child(ConsumeSecretOperation::new(
            ConsumeSecretInput {
                enrollment_id: input.enrollment_id,
                secret_hash: input.secret_hash.clone(),
                node_id: input.node_id.to_string(),
                now: input.now,
            },
        ))))
    }

    fn output(&mut self) -> FinalizeTurn {
        let onboarding_sync_ticket = (self.encoded_ticket.take())
            .ok_or_else(|| BootstrapFinalizeError::Step("no ticket".into()))?;
        Ok(Next::Done(BootstrapFinalizeOutput {
            mode: self.mode()?,
            onboarding_sync_ticket,
        }))
    }
}

/// Tells realm admins that a node joined. A failure is logged and never fails the join.
#[derive(Debug, PartialEq)]
struct OnboardedNoticeOperation {
    realm_id: RealmId,
    node_id: NodeId,
    now_ms: u64,
    ids: aruna_core::id_mint::IdMint,
    emitting: bool,
}

impl Operation for OnboardedNoticeOperation {
    type Output = ();
    type Error = IoError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = aruna_core::id_mint::IdMint::new(entropy);
    }

    fn first(&mut self) -> Result<Next<()>, IoError> {
        let read = ReadAuthorizationOperation::new(self.realm_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        if self.emitting {
            if let Err(error) = result.child::<(), EmitNotificationsError>()? {
                warn!(%error, "Failed to emit onboarding notifications");
            }
            return Ok(Next::Done(()));
        }
        let (realm_id, node_id) = (self.realm_id, self.node_id);
        let read = result.child::<Option<RealmAuthorizationDocument>, ReadAuthorizationError>()?;
        let realm_auth = match read {
            Ok(Some(document)) => document,
            Ok(None) => {
                warn!(realm_id = %realm_id, "Skipping node onboarding notification: no realm authorization document");
                return Ok(Next::Done(()));
            }
            Err(error) => {
                warn!(error = ?error, "Skipping node onboarding notification: realm authorization read failed");
                return Ok(Next::Done(()));
            }
        };
        let records = route_resource_event(
            &ResourceEvent::NodeOnboarded { realm_id, node_id },
            RoutingContext {
                group_auth: None,
                realm_auth: Some(&realm_auth),
                realm_id,
            },
            self.now_ms,
            &mut self.ids,
        );
        if records.is_empty() {
            return Ok(Next::Done(()));
        }
        self.emitting = true;
        let emit = EmitNotificationsOperation::new(EmitNotificationsInput { records });
        Ok(Next::Call(IoCall::child(emit)))
    }
}

impl OnboardedNoticeOperation {
    fn new(realm_id: RealmId, node_id: NodeId) -> Self {
        Self {
            realm_id,
            node_id,
            now_ms: 0,
            ids: aruna_core::id_mint::IdMint::default(),
            emitting: false,
        }
    }
}

/// Derives the sync topics for a ticket's documents so the issuer can add the joiner:
/// shared realm targets ignore placement, user documents ride their shard only if the
/// joiner holds it. Only shared topics may be created; shard topics are join-only.
#[derive(Debug, PartialEq)]
struct SyncTopicsOperation {
    realm_id: RealmId,
    joiner_node_id: NodeId,
    documents: Vec<DocumentTarget>,
}

impl Operation for SyncTopicsOperation {
    type Output = OnboardingSyncTopics;
    type Error = BootstrapFinalizeError;

    fn first(&mut self) -> Result<Next<OnboardingSyncTopics>, BootstrapFinalizeError> {
        let read = GetConfigOperation::new(self.realm_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> Result<Next<OnboardingSyncTopics>, BootstrapFinalizeError> {
        let config = result.child::<RealmConfigDocument, GetConfigError>()??;
        Ok(Next::Done(self.topics(&config)?))
    }
}

impl SyncTopicsOperation {
    fn new(realm_id: RealmId, joiner_node_id: NodeId, ticket: &OnboardingTicket) -> Self {
        Self {
            realm_id,
            joiner_node_id,
            documents: ticket.payload.documents.clone(),
        }
    }

    fn topics(
        &self,
        config: &RealmConfigDocument,
    ) -> Result<OnboardingSyncTopics, BootstrapFinalizeError> {
        let realm_id = self.realm_id;
        let mut topics = OnboardingSyncTopics {
            shared: Vec::new(),
            shard: Vec::new(),
        };
        for document in &self.documents {
            if !document.uses_shard_topic() {
                let topic = document.sync_topic_id(realm_id, &PlacementRef::NIL);
                topics.shared.push(topic);
                continue;
            }
            let DocumentTarget::User { user_id } = document else {
                continue;
            };
            let placement = target_placement_ref(config, document, Default::default());
            if placement == PlacementRef::NIL {
                return Err(BootstrapFinalizeError::UserPlacementUnavailable(*user_id));
            }
            if holds_placement(config, &placement, self.joiner_node_id) {
                topics
                    .shard
                    .push(document.sync_topic_id(realm_id, &placement));
            }
        }
        Ok(topics)
    }
}

#[derive(Debug, PartialEq)]
struct OnboardingSyncTopics {
    shared: Vec<::irokle::TopicId>,
    shard: Vec<::irokle::TopicId>,
}

fn topic_peers_done(result: IoResult) -> Result<(), BootstrapFinalizeError> {
    match result.event()? {
        Event::Net(NetEvent::TopicPeers(Ok(()))) => Ok(()),
        Event::Net(NetEvent::TopicPeers(Err(TopicPeerError::NoNetwork))) => {
            Err(BootstrapFinalizeError::NetHandleUnavailable)
        }
        Event::Net(NetEvent::TopicPeers(Err(TopicPeerError::Failed(error)))) => {
            Err(BootstrapFinalizeError::PeerAdmission(error))
        }
        other => Err(BootstrapFinalizeError::PeerAdmission(format!(
            "unexpected answer {}",
            other.label()
        ))),
    }
}

/// Membership kind an enrollment mode grants the joiner.
fn onboarding_node_kind(mode: OnboardingMode) -> RealmNodeKind {
    match mode {
        OnboardingMode::Management => RealmNodeKind::Management,
        OnboardingMode::Server => RealmNodeKind::Server,
        OnboardingMode::User { owner } => RealmNodeKind::User { owner },
    }
}

fn build_joiner_entry(
    input: &BootstrapFinalizeInput,
) -> Result<NodePlacementEntry, BootstrapFinalizeError> {
    if let Some(label) = reserved_label(&input.node_labels) {
        return Err(BootstrapFinalizeError::ReservedNodeLabel(label.to_string()));
    }
    let (location, weight) =
        normalize_placement_input(input.node_location.as_deref(), input.node_weight)
            .map_err(|_| BootstrapFinalizeError::LongNodeLocation)?;

    let entry = NodePlacementEntry {
        node_id: input.node_id,
        location,
        weight,
        full: false,
        draining: false,
        labels: input.node_labels.clone(),
    };
    // Checked before the secret is bound to the node and the node becomes a member.
    ensure_subject(&entry)
        .map_err(|error| BootstrapFinalizeError::InvalidNodeLabels(error.to_string()))?;
    Ok(entry)
}

fn realm_actor(input: &BootstrapFinalizeInput) -> Actor {
    Actor {
        node_id: input.local_node_id,
        user_id: UserId::nil(input.realm_id),
        realm_id: input.realm_id,
    }
}

#[cfg(test)]
#[path = "bootstrap_finalize_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "finalize_tests.rs"]
mod call_tests;
