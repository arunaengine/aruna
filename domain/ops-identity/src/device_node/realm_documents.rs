//! Keeps a device's copy of the realm-wide documents, fetched by routed reads from peers.
//! Installs never regress, and a marker every peer disagrees with is re-based.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::rows::{HeldChange, outside_answer, outside_call};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::str::FromStr;
use std::time::Duration;

use aruna_core::admin_documents::{AdminDocumentClock, EventOrigin};
use aruna_core::alpn::{ADMISSION_CLOSE, MEMBERSHIP_CLOSE};
use aruna_core::auth::revocation_live;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::effects::{Effect, NetEffect};
use aruna_core::entropy::shuffle;
use aruna_core::events::{Event, NetEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, GROUP_DELETE_KEYSPACE, GROUP_KEYSPACE, MANAGEMENT_URL_KEYSPACE,
    NODE_NAME_KEYSPACE, NODE_PLACE_KEYSPACE, REALM_MARKER_KEYSPACE, REALM_REMOVAL_KEYSPACE,
};
use aruna_core::metadata::AuthToken;
use aruna_core::node::state::{InstallInfoOperation, NodeInfoError};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::read_row;
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::group_delete::{GroupDeletePhase, GroupDeleteRecord};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::synced_folder::SyncRefusal;
use aruna_core::types::{Key, KeySpace, Value};
use aruna_core::user::id::UserId;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tracing::{debug, warn};

use crate::document_repository::{config_of, realm_config};
use crate::forward::transport::{peer_call_within, timed_answer};
use crate::realm::mutate_placement::node_kind;
use crate::realm::node_name::NodeDisplays;
use aruna_core::metadata::protocol::{
    DeviceGroupDocuments, MAX_DEVICE_GROUPS, MetadataTransportMessage, RealmDocuments,
    transport_message_kind,
};
use aruna_core::structs::identity::realm::NodeRealm;

/// Attempts in which every answering peer served a copy the marker does not
/// cover before the marker is treated as wrong. The realm agreeing against a
/// too-high marker is evidence a peer lied.
const REBASE_ATTEMPTS: u32 = 3;

/// Fetches every realm node refused for realm membership, with no successful fetch between
/// them, before the device reports itself removed.
const REMOVAL_REFUSALS: u32 = 2;

/// How many cached groups one reconciliation looks at. Above
/// [`MAX_DEVICE_GROUPS`] so a group installed outside a fetch is still seen.
const GROUP_SCAN_LIMIT: usize = MAX_DEVICE_GROUPS + 8;

/// Whether the realm has removed this device, as repeated membership refusals show.
#[derive(Debug, PartialEq)]
pub struct RealmRemovedOperation {
    realm_id: RealmId,
}

/// The check for a realm removal; see [`RealmRemovedOperation`].
pub fn realm_removed(realm_id: RealmId) -> RealmRemovedOperation {
    RealmRemovedOperation { realm_id }
}

impl Operation for RealmRemovedOperation {
    type Output = bool;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<bool>, IoError> {
        let read = outside_read(REALM_REMOVAL_KEYSPACE, realm_key(self.realm_id));
        Ok(Next::Call(read))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        Ok(Next::Done(
            refusal_count(outside_row(result)) >= REMOVAL_REFUSALS,
        ))
    }
}

/// Counts fetches that every realm peer refused for realm membership; a fetch that installed
/// the documents clears the count. A restarting peer refuses once, so one count proves nothing.
#[derive(Debug, PartialEq)]
struct NoteMembershipOperation {
    realm_id: RealmId,
    refused: bool,
    installed: bool,
    writing: bool,
}

impl NoteMembershipOperation {
    fn new(realm_id: RealmId, refused: bool, installed: bool) -> Self {
        Self {
            realm_id,
            refused,
            installed,
            writing: false,
        }
    }
}

impl Operation for NoteMembershipOperation {
    type Output = ();
    type Error = IoError;

    /// A lost count only shows the removal one refresh later.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<()>, IoError> {
        let key = realm_key(self.realm_id);
        self.writing = self.installed;
        Ok(match (self.installed, self.refused) {
            (true, _) => {
                let row = (REALM_REMOVAL_KEYSPACE, key.into());
                Next::Call(IoCall::Delete(vec![row]))
            }
            (false, true) => Next::Call(outside_read(REALM_REMOVAL_KEYSPACE, key)),
            (false, false) => Next::Done(()),
        })
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        if self.writing {
            result.done()?;
            return Ok(Next::Done(()));
        }
        let refusals = refusal_count(outside_row(result)).saturating_add(1);
        if refusals == REMOVAL_REFUSALS {
            warn!("Every realm node refused this device's realm membership");
        }
        self.writing = true;
        let row = (
            REALM_REMOVAL_KEYSPACE,
            Key::from(realm_key(self.realm_id)),
            Value::from(refusals.to_be_bytes().to_vec()),
        );
        Ok(Next::Call(IoCall::Write(vec![row])))
    }
}

type Fetching = Result<Next<bool>, IoError>;

/// Fetches the realm-wide documents and installs them on this device. The budget bounds only
/// the questions: a silent realm costs that much once and the stored copy keeps serving, and
/// half an install would leave documents of two ages.
#[derive(Debug, PartialEq)]
pub struct FetchDocumentsOperation {
    ids: NodeRealm,
    source: FetchSource,
    budget: Duration,
    step: FetchStep,
    plan: Option<FetchPlan>,
    peers: VecDeque<NodeId>,
    asked: Option<NodeId>,
    selection: Selection,
    installed: bool,
    /// The marker row as this attempt read it.
    marker_row: Option<Value>,
    entropy: u128,
}

/// Where a fetch finds the owner and the peers it asks.
#[derive(Clone, Debug, PartialEq)]
enum FetchSource {
    /// The stored realm configuration.
    Stored,
    /// Supplied by a device that holds no configuration yet.
    Peers { owner: UserId, peers: Vec<NodeId> },
}

/// What the pending call of a document fetch answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FetchStep {
    Config,
    Marker,
    Peer,
    Install,
    MarkBehind,
    Membership,
}

/// The fetch of a device that holds its realm configuration.
pub fn fetch_realm_documents(
    ids: Option<(NodeId, RealmId)>,
    budget: Duration,
) -> FetchDocumentsOperation {
    FetchDocumentsOperation::new(ids, FetchSource::Stored, budget)
}

/// The same fetch for a device that holds no realm configuration yet: owner and peers are
/// supplied instead of read from a stored copy. This is the onboarding path, where the realm
/// documents are what the device is missing.
pub fn fetch_from_peers(
    ids: Option<(NodeId, RealmId)>,
    owner: UserId,
    peers: Vec<NodeId>,
    budget: Duration,
) -> FetchDocumentsOperation {
    let source = FetchSource::Peers { owner, peers };
    FetchDocumentsOperation::new(ids, source, budget)
}

impl Operation for FetchDocumentsOperation {
    type Output = bool;
    type Error = IoError;

    fn seed(&mut self, entropy: u128) {
        self.entropy = entropy;
    }

    fn first(&mut self) -> Fetching {
        let Some((_, realm_id)) = self.ids else {
            return Ok(Next::Done(false));
        };
        match self.source.clone() {
            FetchSource::Stored => Ok(Next::Call(realm_config(realm_id))),
            FetchSource::Peers { owner, peers } => self.start(owner, peers),
        }
    }

    fn next(&mut self, result: IoResult) -> Fetching {
        match self.step {
            FetchStep::Config => self.configured(config_of(result)?),
            FetchStep::Marker => {
                self.marker_row = outside_row(result);
                let marker = marker_of(self.marker_row.clone());
                let plan = self.plan.as_mut().ok_or(IoError::Unfinished)?;
                plan.marker = marker;
                self.peers = plan.peers.clone().into();
                self.ask_next()
            }
            FetchStep::Peer => self.answered(result),
            FetchStep::Install => {
                let installed = result.child::<bool, IoError>()??;
                let refused = self.was_refused();
                self.finish(installed, refused)
            }
            FetchStep::MarkBehind => {
                result.child::<bool, IoError>()?.ok();
                let refused = self.was_refused();
                self.finish(false, refused)
            }
            FetchStep::Membership => {
                if let Err(error) = result.child::<(), IoError>()? {
                    warn!(%error, "Failed to record the realm membership state");
                }
                Ok(Next::Done(self.installed))
            }
        }
    }
}

impl FetchDocumentsOperation {
    fn new(ids: NodeRealm, source: FetchSource, budget: Duration) -> Self {
        Self {
            ids,
            source,
            budget,
            step: FetchStep::Config,
            plan: None,
            peers: VecDeque::new(),
            asked: None,
            selection: Selection::default(),
            installed: false,
            marker_row: None,
            entropy: 0,
        }
    }

    fn plan(&self) -> Result<&FetchPlan, IoError> {
        self.plan.as_ref().ok_or(IoError::Unfinished)
    }

    fn start(&mut self, owner: UserId, peers: Vec<NodeId>) -> Fetching {
        let ids = self.ids.ok_or(IoError::Unfinished)?;
        let plan = FetchPlan::new(ids, owner, peers);
        let read = outside_read(REALM_MARKER_KEYSPACE, realm_key(plan.realm_id));
        self.plan = Some(plan);
        self.step = FetchStep::Marker;
        Ok(Next::Call(read))
    }

    /// A different node answers first every time, so one lagging peer never owns this device's
    /// view of the realm.
    fn configured(&mut self, config: Option<RealmConfigDocument>) -> Fetching {
        let (Some(config), Some((node_id, _))) = (config, self.ids) else {
            return Ok(Next::Done(false));
        };
        let Some(owner) = node_kind(&config, node_id).and_then(|kind| kind.owner()) else {
            return Ok(Next::Done(false));
        };
        let mut peers = realm_peers(&config, node_id);
        shuffle(&mut peers, self.entropy);
        self.start(owner, peers)
    }

    /// Asks the realm's nodes in turn, stopping at the first copy that covers the marker.
    fn ask_next(&mut self) -> Fetching {
        let auth = self.plan()?.auth.clone();
        while !self.budget.is_zero() {
            let Some(peer) = self.peers.pop_front() else {
                return self.asked_all();
            };
            let message = MetadataTransportMessage::FetchRealmDocuments {
                auth_token: AuthToken::internal(auth.clone()),
            };
            match peer_call_within(peer, &message, self.budget) {
                Ok(call) => {
                    self.asked = Some(peer);
                    self.step = FetchStep::Peer;
                    return Ok(Next::Call(call));
                }
                Err(error) => {
                    debug!(%peer, %error, "Could not reach a realm node for the documents");
                }
            }
        }
        // The budget ran out: this attempt says nothing about the realm.
        self.finish(false, false)
    }

    fn answered(&mut self, result: IoResult) -> Fetching {
        let peer = self.asked.take().ok_or(IoError::Unfinished)?;
        let (answer, elapsed) = timed_answer(result)?;
        self.budget = self.budget.saturating_sub(elapsed);
        let (realm_id, clock) = {
            let plan = self.plan()?;
            (plan.realm_id, plan.marker.clock.clone())
        };
        match answer {
            Ok(MetadataTransportMessage::FetchedRealmDocuments {
                result: Ok(documents),
            }) => {
                let Some(accepted) = accept(documents, realm_id) else {
                    warn!(%peer, "A realm node served a configuration this device refuses");
                    return self.ask_next();
                };
                if self.selection.offer(accepted, &clock) {
                    return self.asked_all();
                }
                debug!(%peer, "A realm node offered an older realm configuration");
            }
            Ok(MetadataTransportMessage::FetchedRealmDocuments {
                result: Err(refusal),
            }) => {
                debug!(%peer, ?refusal, "A realm node refused the document fetch");
                // An authorization verdict is the same at every peer.
                if matches!(refusal, SyncRefusal::Unauthorized | SyncRefusal::Forbidden) {
                    self.selection = Selection::default();
                    return self.asked_all();
                }
            }
            Ok(other) => {
                let message = transport_message_kind(&other);
                debug!(%peer, %message, "Unexpected answer to a document fetch");
            }
            Err(error) => {
                if membership_refused(&error) {
                    self.selection.membership_refusals += 1;
                }
                debug!(%peer, %error, "Could not reach a realm node for the documents");
            }
        }
        self.ask_next()
    }

    /// Installs the best copy found, or counts an attempt that found only older ones.
    fn asked_all(&mut self) -> Fetching {
        let selection = std::mem::take(&mut self.selection);
        let mut plan = self.plan()?.clone();
        let refused = !plan.peers.is_empty() && selection.membership_refusals == plan.peers.len();
        self.selection.membership_refusals = usize::from(refused);
        let accepted = match (selection.current, selection.behind) {
            (Some(accepted), _) => accepted,
            (None, Some(behind)) => {
                let (rebase, attempts) = rebase_after(plan.marker.behind);
                if !rebase {
                    debug!(
                        attempts,
                        "Every realm node answered below this device's marker"
                    );
                    let marker = RealmMarker {
                        clock: plan.marker.clock.clone(),
                        behind: attempts,
                    };
                    self.step = FetchStep::MarkBehind;
                    let seen = self.marker_row.take();
                    return Ok(Next::Call(marker_write(plan.realm_id, seen, &marker)?));
                }
                warn!("Re-basing this device's realm marker on what its realm answers");
                behind
            }
            (None, None) => return self.finish(false, refused),
        };
        // The documents are those of the owner the fetched configuration names.
        let kind = node_kind(&accepted.config, plan.node_id);
        plan.owner = kind.and_then(|kind| kind.owner()).unwrap_or(plan.owner);
        // A merge between a realm node's two reads leaves the old owner's profile in the answer.
        let profile = accepted.documents.owner.as_deref().map(User::from_bytes);
        if matches!(profile, Some(Ok(user)) if user.user_id != plan.owner) {
            return self.finish(false, refused);
        }
        self.step = FetchStep::Install;
        let install = InstallDocumentsOperation::new(plan, accepted, 0);
        Ok(Next::Call(IoCall::child(install)))
    }

    /// A fetch from the stored configuration keeps count of the realm's refusals.
    fn finish(&mut self, installed: bool, refused: bool) -> Fetching {
        if self.source != FetchSource::Stored {
            return Ok(Next::Done(installed));
        }
        let note = NoteMembershipOperation::new(self.plan()?.realm_id, refused, installed);
        self.installed = installed;
        self.step = FetchStep::Membership;
        Ok(Next::Call(IoCall::child(note)))
    }

    fn was_refused(&self) -> bool {
        self.selection.membership_refusals > 0
    }
}

type Installing = Result<Next<bool>, IoError>;

/// Writes the fetched copies where every local read already looks for them, in one batch with
/// the marker they were accepted at: a half-installed copy would leave the device judging itself
/// by two ages of the realm at once.
#[derive(Debug, PartialEq)]
struct InstallDocumentsOperation {
    plan: FetchPlan,
    accepted: Accepted,
    behind: u32,
    step: InstallStep,
    stored: StoredCopies,
    groups: Vec<DeviceGroupDocuments>,
    config: Option<RealmConfigDocument>,
    now_ms: u64,
}

/// What the pending call of an install answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InstallStep {
    Stored,
    Groups,
    NodeInfos,
    Marker,
    Documents,
    Peers,
}

/// The stored copies an install compares the fetched ones with.
#[derive(Debug, Default, PartialEq)]
struct StoredCopies {
    config: Option<Value>,
    authorization: Option<Value>,
    owner: Option<Value>,
    urls: Vec<String>,
    displays: NodeDisplays,
}

impl Operation for InstallDocumentsOperation {
    type Output = bool;
    type Error = IoError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Installing {
        Ok(Next::Call(self.stored_read()))
    }

    fn next(&mut self, result: IoResult) -> Installing {
        match self.step {
            InstallStep::Stored => {
                self.keep_stored(result);
                self.step = InstallStep::Groups;
                Ok(Next::Call(IoCall::child(installed_group_docs())))
            }
            InstallStep::Groups => {
                self.groups = result.child::<Vec<DeviceGroupDocuments>, IoError>()??;
                self.step = InstallStep::NodeInfos;
                let infos = self.accepted.documents.node_infos.clone();
                Ok(Next::Call(IoCall::child(InstallInfoOperation::new(infos))))
            }
            InstallStep::NodeInfos => match result.child::<(), NodeInfoError>()? {
                Ok(()) => self.compare(),
                Err(error) => {
                    warn!(%error, "Failed to install the fetched node info documents");
                    Ok(Next::Done(false))
                }
            },
            InstallStep::Marker => Ok(Next::Done(written(result)?)),
            InstallStep::Documents => {
                if !written(result)? {
                    return Ok(Next::Done(false));
                }
                // The peer set and the node kinds this device enforces follow the copy it
                // just installed, exactly as they follow a synced one on a realm node.
                let config = self.config.take().ok_or(IoError::Unfinished)?;
                let effect = NetEffect::RefreshDocumentPeers(Box::new(config));
                self.step = InstallStep::Peers;
                Ok(Next::Call(IoCall::from(Effect::Net(effect))))
            }
            InstallStep::Peers => {
                match result.event()? {
                    Event::Net(NetEvent::DocumentPeers(Err(error))) => {
                        warn!(%error, "Failed to apply the fetched realm configuration");
                    }
                    Event::Net(NetEvent::DocumentPeers(Ok(()))) => {}
                    other => {
                        return Err(IoError::Unexpected {
                            expected: "Event::Net(NetEvent::DocumentPeers)",
                            got: other.label(),
                        });
                    }
                }
                let owner = self.plan.owner;
                debug!(%owner, "Installed the realm documents on this device");
                Ok(Next::Done(true))
            }
        }
    }
}

impl InstallDocumentsOperation {
    fn new(plan: FetchPlan, accepted: Accepted, behind: u32) -> Self {
        Self {
            now_ms: 0,
            plan,
            accepted,
            behind,
            step: InstallStep::Stored,
            stored: StoredCopies::default(),
            groups: Vec::new(),
            config: None,
        }
    }

    fn realm(&self) -> DocumentTarget {
        DocumentTarget::RealmConfig {
            realm_id: self.plan.realm_id,
        }
    }

    fn authorization(&self) -> DocumentTarget {
        DocumentTarget::RealmAuthorization {
            realm_id: self.plan.realm_id,
        }
    }

    fn owner(&self) -> DocumentTarget {
        DocumentTarget::User {
            user_id: self.plan.owner,
        }
    }

    fn actor(&self) -> Actor {
        Actor {
            node_id: self.plan.node_id,
            user_id: self.plan.owner,
            realm_id: self.plan.realm_id,
        }
    }

    fn stored_read(&self) -> IoCall {
        let realm_id = self.plan.realm_id;
        let reads = vec![
            document_read(&self.realm()),
            document_read(&self.authorization()),
            document_read(&self.owner()),
            realm_row(MANAGEMENT_URL_KEYSPACE, realm_id),
            realm_row(NODE_NAME_KEYSPACE, realm_id),
            realm_row(NODE_PLACE_KEYSPACE, realm_id),
        ];
        outside_call(IoCall::Read(reads))
    }

    fn keep_stored(&mut self, result: IoResult) {
        let rows = outside_answer(result).and_then(|read| read.values());
        let Ok(rows) = rows else {
            warn!("Failed to read the installed realm documents");
            return;
        };
        let row = |index: usize| rows.get(index).cloned().flatten();
        self.stored = StoredCopies {
            config: row(0),
            authorization: row(1),
            owner: row(2),
            urls: decoded_or_default(row(3).as_ref()),
            displays: NodeDisplays {
                names: decoded_or_default::<BTreeMap<_, _>>(row(4).as_ref()),
                places: decoded_or_default::<BTreeMap<_, _>>(row(5).as_ref()),
            },
        };
    }

    /// Compares the answer with what is stored, then writes what changed.
    fn compare(&mut self) -> Installing {
        let mut config = self.accepted.config.clone();
        let installed = (self.stored.config.as_deref())
            .and_then(|bytes| RealmConfigDocument::from_bytes(bytes).ok());
        if let Some(installed) = installed {
            keep_revocations(&mut config, &installed, self.now_ms / 1000);
        }
        let Ok(bytes) = config.to_bytes(&self.actor()) else {
            warn!("A fetched realm configuration could not be stored");
            return Ok(Next::Done(false));
        };
        let marker = RealmMarker {
            clock: self.accepted.clock.clone(),
            behind: self.behind,
        };
        let Ok(marker_bytes) = postcard::to_allocvec(&marker) else {
            return Ok(Next::Done(false));
        };
        let documents = &self.accepted.documents;
        let stored = &self.stored;
        let unchanged = stored.config.as_deref() == Some(bytes.as_slice())
            && stored.authorization.as_deref() == documents.realm_authorization.as_deref()
            && stored.owner.as_deref() == documents.owner.as_deref()
            && self.groups == documents.groups
            && stored.urls == documents.management_urls
            && stored.displays.names == documents.node_names
            && stored.displays.places == documents.node_places;
        let marker_row = marker_row(self.plan.realm_id, marker_bytes);
        if unchanged {
            // Nothing but the marker moves: writing the documents again would re-register
            // every realm peer on every beat for a copy this device already holds.
            if marker == self.plan.marker {
                return Ok(Next::Done(true));
            }
            debug!("This device already holds the realm documents it fetched");
            self.step = InstallStep::Marker;
            return Ok(Next::Call(IoCall::child(WriteDocumentsOperation::new(
                vec![marker_row],
            ))));
        }
        let Some(writes) = self.document_writes(bytes, marker_row) else {
            return Ok(Next::Done(false));
        };
        self.config = Some(config);
        self.step = InstallStep::Documents;
        Ok(Next::Call(IoCall::child(WriteDocumentsOperation::new(
            writes,
        ))))
    }

    fn document_writes(
        &self,
        config: Vec<u8>,
        marker: (KeySpace, Key, Value),
    ) -> Option<Vec<(KeySpace, Key, Value)>> {
        let documents = &self.accepted.documents;
        let realm_id = self.plan.realm_id;
        let actor = self.actor();
        let mut writes = vec![marker, document_row(&self.realm(), config)];
        if let Some(authorization) = &documents.realm_authorization {
            writes.push(document_row(&self.authorization(), authorization.clone()));
        }
        if let Some(owner) = &documents.owner {
            writes.push(document_row(&self.owner(), owner.clone()));
        }
        for group in &documents.groups {
            let Some(group_writes) = group_doc_writes(group, &actor) else {
                let group_id = group.group.group_id;
                warn!(%group_id, "A fetched group could not be stored");
                return None;
            };
            writes.extend(group_writes);
        }
        let mut encoded = |key_space: KeySpace,
                           bytes: Result<Vec<u8>, postcard::Error>,
                           what: &str| match bytes {
            Ok(bytes) => {
                let (space, key) = realm_row(key_space, realm_id);
                writes.push((space, key, Value::from(bytes)));
                true
            }
            Err(_) => {
                warn!(what, "Fetched realm documents could not be stored");
                false
            }
        };
        let urls = postcard::to_allocvec(&documents.management_urls);
        let places = postcard::to_allocvec(&documents.node_places);
        let names = postcard::to_allocvec(&documents.node_names);
        let all = encoded(MANAGEMENT_URL_KEYSPACE, urls, "management urls")
            && encoded(NODE_PLACE_KEYSPACE, places, "node places")
            && encoded(NODE_NAME_KEYSPACE, names, "node display names");
        all.then_some(writes)
    }
}

/// The group documents this device holds, in the group-id order both the scan and a serving
/// node's listing produce, so a fetched set compares directly. A group whose two rows disagree
/// is treated as absent and reinstalled.
#[derive(Debug, PartialEq)]
pub struct InstalledGroupsOperation {
    groups: Vec<Group>,
    scanned: bool,
}

/// The read of the installed group documents; see [`InstalledGroupsOperation`].
pub fn installed_group_docs() -> InstalledGroupsOperation {
    InstalledGroupsOperation {
        groups: Vec::new(),
        scanned: false,
    }
}

impl Operation for InstalledGroupsOperation {
    type Output = Vec<DeviceGroupDocuments>;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<Self::Output>, IoError> {
        let page = IoCall::Page {
            space: GROUP_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: None,
            limit: GROUP_SCAN_LIMIT,
        };
        Ok(Next::Call(outside_call(page)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, IoError> {
        let answer = outside_answer(result);
        if self.scanned {
            let rows = answer.and_then(|read| read.values()).unwrap_or_default();
            let groups = std::mem::take(&mut self.groups);
            let documents = (groups.into_iter().zip(rows))
                .filter_map(|(group, row)| {
                    let authorization = GroupAuthorizationDocument::from_bytes(&row?).ok()?;
                    Some(DeviceGroupDocuments {
                        group,
                        authorization,
                    })
                })
                .collect();
            return Ok(Next::Done(documents));
        }
        let Ok(IoResult::Page { rows, .. }) = answer else {
            return Ok(Next::Done(Vec::new()));
        };
        self.groups = (rows.iter())
            .filter_map(|(_, value)| Group::from_bytes(value).ok())
            .collect();
        self.scanned = true;
        let reads = (self.groups.iter())
            .map(|group| {
                document_read(&DocumentTarget::GroupAuthorization {
                    group_id: group.group_id,
                })
            })
            .collect();
        Ok(Next::Call(outside_call(IoCall::Read(reads))))
    }
}

/// Why fetched documents were not written.
#[derive(Clone, Debug, thiserror::Error, PartialEq)]
#[error("{0}")]
pub struct DocumentWriteError(String);

impl From<IoError> for DocumentWriteError {
    fn from(error: IoError) -> Self {
        Self(error.to_string())
    }
}

/// Writes document rows in one transaction; the rows of a group this device saw deleted stay
/// out, so a deleted group never comes back from a cached copy.
#[derive(Debug, PartialEq)]
struct WriteDocumentsOperation {
    writes: Vec<(KeySpace, Key, Value)>,
    groups: Vec<(KeySpace, Key)>,
    writing: bool,
}

impl Operation for WriteDocumentsOperation {
    type Output = ();
    type Error = DocumentWriteError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<()>, DocumentWriteError> {
        match self.groups.is_empty() {
            true => self.write(),
            false => Ok(Next::Call(IoCall::Read(self.groups.clone()))),
        }
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, DocumentWriteError> {
        if self.writing {
            result.done()?;
            return Ok(Next::Done(()));
        }
        let mut closed = BTreeSet::new();
        for ((_, key), row) in self.groups.iter().zip(result.values()?) {
            let Some(row) = row else {
                continue;
            };
            let record = GroupDeleteRecord::from_bytes(&row)
                .map_err(|error| DocumentWriteError(error.to_string()))?;
            if record.phase == GroupDeletePhase::Deleted {
                closed.insert(key.clone());
            }
        }
        self.writes.retain(|(space, key, _)| {
            !matches!(*space, GROUP_KEYSPACE | AUTH_KEYSPACE) || !closed.contains(key)
        });
        self.write()
    }
}

impl WriteDocumentsOperation {
    fn new(writes: Vec<(KeySpace, Key, Value)>) -> Self {
        let groups = (writes.iter())
            .filter(|(space, _, _)| *space == GROUP_KEYSPACE)
            .map(|(_, key, _)| (GROUP_DELETE_KEYSPACE, key.clone()))
            .collect();
        Self {
            writes,
            groups,
            writing: false,
        }
    }

    fn write(&mut self) -> Result<Next<()>, DocumentWriteError> {
        self.writing = true;
        Ok(Next::Call(IoCall::Write(std::mem::take(&mut self.writes))))
    }
}

/// Writes one group's documents where every local read already looks for them, so a group the
/// owner just created answers before the next fetch.
#[derive(Debug, PartialEq)]
pub struct InstallGroupOperation {
    writes: Option<WriteDocumentsOperation>,
}

/// The install of one group's documents; see [`InstallGroupOperation`].
pub fn install_group_docs(
    actor: &Actor,
    group: &Group,
    authorization: &GroupAuthorizationDocument,
) -> InstallGroupOperation {
    let documents = DeviceGroupDocuments {
        group: group.clone(),
        authorization: authorization.clone(),
    };
    let writes = group_doc_writes(&documents, actor);
    InstallGroupOperation {
        writes: writes.map(|writes| WriteDocumentsOperation::new(writes.to_vec())),
    }
}

impl Operation for InstallGroupOperation {
    type Output = bool;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<bool>, IoError> {
        match self.writes.take() {
            Some(write) => Ok(Next::Call(IoCall::child(write))),
            None => Ok(Next::Done(false)),
        }
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        Ok(Next::Done(written(result)?))
    }
}

/// The management api urls a realm node last served this device, in the order it served them.
/// A device holds no peer node-info document, so relaying a management-only route has no other
/// target.
#[derive(Debug, PartialEq)]
pub struct ManagementUrlsOperation {
    realm_id: RealmId,
}

/// The read of the installed management urls; see [`ManagementUrlsOperation`].
pub fn installed_management_urls(realm_id: RealmId) -> ManagementUrlsOperation {
    ManagementUrlsOperation { realm_id }
}

impl Operation for ManagementUrlsOperation {
    type Output = Vec<String>;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<Vec<String>>, IoError> {
        let key = realm_key(self.realm_id);
        Ok(Next::Call(outside_read(MANAGEMENT_URL_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Vec<String>>, IoError> {
        Ok(Next::Done(decoded_or_default(outside_row(result).as_ref())))
    }
}

/// The node display names and map places a realm node last served this device; empty before the
/// first copy.
#[derive(Debug, PartialEq)]
pub struct InstalledDisplaysOperation {
    realm_id: RealmId,
}

/// The read of the installed node displays; see [`InstalledDisplaysOperation`].
pub fn installed_displays(realm_id: RealmId) -> InstalledDisplaysOperation {
    InstalledDisplaysOperation { realm_id }
}

impl Operation for InstalledDisplaysOperation {
    type Output = NodeDisplays;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<NodeDisplays>, IoError> {
        let reads = vec![
            realm_row(NODE_NAME_KEYSPACE, self.realm_id),
            realm_row(NODE_PLACE_KEYSPACE, self.realm_id),
        ];
        Ok(Next::Call(outside_call(IoCall::Read(reads))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<NodeDisplays>, IoError> {
        let rows = (outside_answer(result).and_then(|read| read.values())).unwrap_or_default();
        let row = |index: usize| rows.get(index).cloned().flatten();
        Ok(Next::Done(NodeDisplays {
            names: decoded_or_default(row(0).as_ref()),
            places: decoded_or_default(row(1).as_ref()),
        }))
    }
}

/// What the device accepted last, and how often the realm has disagreed with it
/// since. Device-local: it is the memory that keeps a copy from going backwards.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct RealmMarker {
    clock: AdminDocumentClock,
    behind: u32,
}

/// One fetch attempt: who this device is, whom it may ask, and what it holds.
#[derive(Clone, Debug, PartialEq)]
struct FetchPlan {
    realm_id: RealmId,
    node_id: NodeId,
    owner: UserId,
    auth: AuthContext,
    peers: Vec<NodeId>,
    marker: RealmMarker,
}

impl FetchPlan {
    fn new((node_id, realm_id): (NodeId, RealmId), owner: UserId, peers: Vec<NodeId>) -> Self {
        Self {
            realm_id,
            node_id,
            owner,
            auth: AuthContext {
                user_id: owner,
                realm_id,
                path_restrictions: None,
                session: None,
            },
            peers,
            marker: RealmMarker::default(),
        }
    }
}

/// One answer worth keeping, with the configuration it carries decoded once.
#[derive(Clone, Debug, PartialEq)]
struct Accepted {
    documents: RealmDocuments,
    config: RealmConfigDocument,
    /// The answer's clock, counting only origins its own configuration names.
    clock: AdminDocumentClock,
}

/// The best of what the peers answered: one copy that covers the marker, or a
/// copy two peers agreed on below it.
#[derive(Debug, Default, PartialEq)]
struct Selection {
    current: Option<Accepted>,
    behind: Option<Accepted>,
    candidates: Vec<Accepted>,
    /// Peers that closed the connection because their realm no longer admits this device.
    membership_refusals: usize,
}

impl Selection {
    /// Offers one answer, and says whether the search may stop: it may as soon
    /// as a copy covers the marker.
    fn offer(&mut self, accepted: Accepted, installed: &AdminDocumentClock) -> bool {
        let origins = realm_origins(&accepted.config);
        if covers(&accepted.clock, installed, &origins) {
            self.current = Some(accepted);
            return true;
        }
        let agreed = self.candidates.iter().any(|candidate| {
            candidate.clock == accepted.clock && candidate.documents == accepted.documents
        });
        if agreed {
            let further = self
                .behind
                .as_ref()
                .is_none_or(|best| covers(&accepted.clock, &best.clock, &origins));
            if further {
                self.behind = Some(accepted);
            }
        } else {
            self.candidates.push(accepted);
        }
        false
    }
}

/// Whether a request error is a peer closing the connection because its realm does not admit
/// this device: a new connection is refused at admission, an open one on a membership change.
fn membership_refused(error: &str) -> bool {
    [ADMISSION_CLOSE, MEMBERSHIP_CLOSE]
        .iter()
        .any(|reason| error.contains(&format!("closed by peer: {reason}")))
}

/// Whether an attempt that found only copies below the marker may re-base it,
/// and what the attempt count becomes.
fn rebase_after(behind: u32) -> (bool, u32) {
    let attempts = behind.saturating_add(1);
    match attempts >= REBASE_ATTEMPTS {
        true => (true, 0),
        false => (false, attempts),
    }
}

fn outside_read(key_space: KeySpace, key: Vec<u8>) -> IoCall {
    outside_call(read_row(key_space, key))
}

/// The row an outside read found; an absent, unreadable row is none.
fn outside_row(result: IoResult) -> Option<Value> {
    outside_answer(result)
        .and_then(|read| read.value())
        .ok()
        .flatten()
}

fn realm_key(realm_id: RealmId) -> Vec<u8> {
    realm_id.as_bytes().to_vec()
}

/// The refusal count a stored row holds.
fn refusal_count(row: Option<Value>) -> u32 {
    row.and_then(|bytes| <[u8; 4]>::try_from(bytes.as_ref()).ok())
        .map_or(0, u32::from_be_bytes)
}

/// Stores the marker while the row still is `seen`, so an install that ended meanwhile keeps
/// its newer one.
fn marker_write(
    realm_id: RealmId,
    seen: Option<Value>,
    marker: &RealmMarker,
) -> Result<IoCall, IoError> {
    let bytes = postcard::to_allocvec(marker).map_err(|error| IoError::Codec(error.to_string()))?;
    let (space, key, value) = marker_row(realm_id, bytes);
    let change = HeldChange {
        held: vec![(space, key.clone(), seen)],
        writes: vec![(space, key, value)],
        ..HeldChange::default()
    };
    Ok(change.into_call())
}

fn marker_row(realm_id: RealmId, bytes: Vec<u8>) -> (KeySpace, Key, Value) {
    (
        REALM_MARKER_KEYSPACE,
        Key::from(realm_key(realm_id)),
        Value::from(bytes),
    )
}

/// The marker a stored row holds. An absent one reads as nothing seen, which accepts the first
/// copy and refuses nothing.
fn marker_of(row: Option<Value>) -> RealmMarker {
    row.and_then(|bytes| postcard::from_bytes(&bytes).ok())
        .unwrap_or_default()
}

/// Decodes one answer and keeps it only if it is this realm's configuration.
/// The clock it carries is trimmed to the nodes that configuration names, so a
/// peer cannot inflate the marker with origins the realm does not have.
fn accept(mut documents: RealmDocuments, realm_id: RealmId) -> Option<Accepted> {
    let config = RealmConfigDocument::from_bytes(&documents.realm_config).ok()?;
    if config.realm_id != realm_id {
        return None;
    }
    documents.groups.truncate(MAX_DEVICE_GROUPS);
    let clock = trim_clock(&documents.clock, &realm_origins(&config));
    Some(Accepted {
        documents,
        config,
        clock,
    })
}

/// Whether `offered` has seen everything `installed` has, counting the realm's
/// own nodes alone. An origin the realm does not name is one a peer invented,
/// and it never keeps a legitimate copy out.
fn covers(
    offered: &AdminDocumentClock,
    installed: &AdminDocumentClock,
    origins: &BTreeSet<NodeId>,
) -> bool {
    installed
        .origins
        .iter()
        .filter(|(origin, _)| named(origin, origins))
        .all(|(origin, seq)| offered.sequence_for(*origin) >= *seq)
}

/// The same clock without the origins the realm does not name.
fn trim_clock(clock: &AdminDocumentClock, origins: &BTreeSet<NodeId>) -> AdminDocumentClock {
    AdminDocumentClock {
        origins: clock
            .origins
            .iter()
            .filter(|(origin, _)| named(origin, origins))
            .map(|(origin, seq)| (*origin, *seq))
            .collect(),
    }
}

fn named(origin: &EventOrigin, origins: &BTreeSet<NodeId>) -> bool {
    origins.iter().any(|node_id| origin.belongs_to(node_id))
}

/// The nodes that may author the realm's documents, as one configuration names
/// them.
fn realm_origins(config: &RealmConfigDocument) -> BTreeSet<NodeId> {
    config
        .nodes
        .iter()
        .filter(|node| node.kind.is_sync_eligible())
        .filter_map(|node| NodeId::from_str(&node.node_id).ok())
        .collect()
}

/// The realm's own nodes, in configuration order. A device asks infrastructure
/// only: another device holds nothing it could serve.
fn realm_peers(config: &RealmConfigDocument, node_id: NodeId) -> Vec<NodeId> {
    config
        .nodes
        .iter()
        .filter(|node| node.kind.is_sync_eligible())
        .filter_map(|node| NodeId::from_str(&node.node_id).ok())
        .filter(|peer| *peer != node_id)
        .collect()
}

/// One document's place in storage.
fn document_read(target: &DocumentTarget) -> (KeySpace, Key) {
    (target.storage_keyspace(), target.storage_key())
}

fn document_row(target: &DocumentTarget, bytes: Vec<u8>) -> (KeySpace, Key, Value) {
    (
        target.storage_keyspace(),
        target.storage_key(),
        Value::from(bytes),
    )
}

fn decoded_or_default<T: DeserializeOwned + Default>(row: Option<&Value>) -> T {
    row.and_then(|bytes| postcard::from_bytes(bytes).ok())
        .unwrap_or_default()
}

fn realm_row(key_space: KeySpace, realm_id: RealmId) -> (KeySpace, Key) {
    (key_space, Key::from(realm_key(realm_id)))
}

/// Whether a child write of documents went through.
fn written(result: IoResult) -> Result<bool, IoError> {
    Ok(match result.child::<(), DocumentWriteError>()? {
        Ok(()) => true,
        Err(error) => {
            warn!(%error, "Failed to install the fetched realm documents");
            false
        }
    })
}

/// Carries the device's own revocations into the copy it is about to install.
/// A revoked token stays revoked here whatever the answer forgot, and the floor
/// only ever rises.
fn keep_revocations(fetched: &mut RealmConfigDocument, installed: &RealmConfigDocument, now: u64) {
    fetched.revocation_floor = fetched.revocation_floor.max(installed.revocation_floor);
    for entry in &installed.revoked_tokens {
        if !revocation_live(entry.expires_at, now) {
            continue;
        }
        if !fetched
            .revoked_tokens
            .iter()
            .any(|kept| kept.token_hash == entry.token_hash)
        {
            fetched.revoked_tokens.push(entry.clone());
        }
    }
}

/// The two rows one group occupies, encoded as a realm node encodes them.
fn group_doc_writes(
    documents: &DeviceGroupDocuments,
    actor: &Actor,
) -> Option<[(&'static str, Key, Value); 2]> {
    let group_id = documents.group.group_id;
    let group = DocumentTarget::Group { group_id };
    let authorization = DocumentTarget::GroupAuthorization { group_id };
    Some([
        (
            group.storage_keyspace(),
            group.storage_key(),
            Value::from(documents.group.to_bytes(actor).ok()?),
        ),
        (
            authorization.storage_keyspace(),
            authorization.storage_key(),
            Value::from(documents.authorization.to_bytes(actor).ok()?),
        ),
    ])
}

#[cfg(test)]
#[path = "realm_documents_tests.rs"]
mod tests;
