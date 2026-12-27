//! Sends net effects through the net handle and answers them when this node has none.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::position::{open_position, seal_position};
use aruna_blob::native::{body_stream, send_request};
use aruna_core::compute::Secret;
use aruna_core::structs::identity::node_layout::PageError;
use rand::distr::Alphanumeric;
use rand::{RngExt, rng};
use std::sync::Arc;

use aruna_core::alpn::Alpn;
use aruna_core::document::{DocumentEffect, DocumentNetEvent, DocumentSyncPublish, DocumentTarget};
use aruna_core::effects::{CatchUpEffect, Effect, NetEffect};
use aruna_core::errors::StagingSourceError;
use aruna_core::events::{
    CatchUpEvent, Event, ExecutionSignEvent, JobControlEvent, NetError, NetEvent, PolicySignEvent,
    SnapshotSignEvent, StatementSignEvent, VaultSignEvent,
};
use aruna_core::handle::Handle;
use aruna_core::heartbeat::{HEARTBEAT_IO_TIMEOUT, HeartbeatEffect, HeartbeatEvent, HolderFacts};
use aruna_core::id::NodeId;
use aruna_core::member_read::{MemberFetch, TrailerSeal};
use aruna_core::native_reference::{
    DelegatedBody, DelegatedReadEffect, GrantedBody, GrantedReadEffect, NativeAuthority,
    NativeReferenceRequest, NativeReferenceResponse,
};
use aruna_core::outbound::{OutboundEvent, RangeListing};
use aruna_core::repository::credential::CredentialOpen;
use aruna_core::stream::ByteStream;
use aruna_core::structs::execution::source_access::SourceMetadata;
use aruna_core::structs::storage::distribution::delegation::{
    BodyTrailer, Delegation, SignedDelegation,
};
use aruna_core::structs::storage::read_grant::SignedRequest;
use aruna_egress::OutboundHandle;
use aruna_egress::member_read::{MEMBERS, MemberClients, fetch_member};
use aruna_egress::range_listing::{ListingSigner, list_range};
use aruna_p2p::NetHandle;
use aruna_p2p::streams::BiStream;
use tokio::io::AsyncWriteExt;
use tokio::time::timeout;
use tracing::warn;

use crate::driver::DriverContext;
use aruna_core::events::TopicPeerError;

/// Why signing fails on a node without a net handle, which holds the node key.
const UNAVAILABLE: &str = "net transport unavailable";

pub(super) async fn dispatch_net(effect: NetEffect, context: &DriverContext) -> Event {
    let effect = match record_watch(effect, context.net_handle.as_ref()) {
        Ok(recorded) => return recorded,
        Err(effect) => effect,
    };
    let effect = match set_topic_peers(effect, context).await {
        Ok(answered) => return answered,
        Err(effect) => effect,
    };
    if let NetEffect::MigratedPage { peer, value, index } = effect {
        let page = match context.net_handle.as_ref() {
            Some(net) => net.fetch_migrated_page(peer, value, index).await,
            None => Err(PageError::Refused("no network".to_string())),
        };
        return Event::Net(NetEvent::MigratedPage(page));
    }
    if let NetEffect::ConfigCatchUp(step) = effect {
        return Event::Net(NetEvent::ConfigCatchUp(catch_up(*step, context).await));
    }
    if let NetEffect::GrantedRead(read) = effect {
        return Event::Net(NetEvent::GrantedRead(granted_read(*read, context).await));
    }
    if let NetEffect::SealPosition(position) = effect {
        return Event::Net(NetEvent::PositionSealed(seal_position(&position)));
    }
    if let NetEffect::OpenPosition(position) = effect {
        return Event::Net(NetEvent::PositionOpened(open_position(&position)));
    }
    if let NetEffect::DrawSecret(length) = effect {
        return Event::Net(NetEvent::SecretDrawn(draw_secret(length)));
    }
    if let NetEffect::FederationSign(bytes) = effect {
        return Event::Net(NetEvent::FederationSigned(federation_sign(&bytes, context)));
    }
    if let NetEffect::OpenCredential(open) = effect {
        return Event::Net(NetEvent::CredentialOpened(open_credential(&open, context)));
    }
    if let NetEffect::AvoidHolder { node_id, now_ms } = effect {
        context.avoid_holder(node_id, now_ms);
        return Event::Net(NetEvent::HolderAvoided);
    }
    if let NetEffect::DelegatedRead(read) = effect {
        let answer = delegated_read(*read, context).await;
        return Event::Net(NetEvent::DelegatedRead(answer));
    }
    if let NetEffect::DocumentSync(DocumentEffect::ReloadRealmPeers) = effect {
        return Event::Net(NetEvent::DocumentSync(reload_peers(context).await));
    }
    if let NetEffect::RefreshDocumentPeers(config) = effect {
        let refreshed = match &context.net_handle {
            Some(net_handle) => (net_handle.refresh_document_peers(&config).await)
                .map(|_| ())
                .map_err(|error| error.to_string()),
            None => Err(UNAVAILABLE.to_string()),
        };
        return Event::Net(NetEvent::DocumentPeers(refreshed));
    }
    if let Some(net_handle) = &context.net_handle {
        Box::pin(net_handle.send_effect(Effect::Net(effect))).await
    } else {
        match effect {
            NetEffect::DocumentSync(DocumentEffect::PublishDocuments { documents, .. }) => {
                Event::Net(NetEvent::DocumentSync(
                    DocumentNetEvent::DocumentsPublished {
                        targets: publication_targets(&documents),
                        lineages: vec![None; documents.len()],
                        settled: Vec::new(),
                    },
                ))
            }
            // Sign effects keep their own unavailable answer, as when the runner signed them.
            NetEffect::PolicySign(_) => Event::Net(NetEvent::PolicySign(
                PolicySignEvent::Unavailable(UNAVAILABLE.to_string()),
            )),
            NetEffect::VaultSign(_) => Event::Net(NetEvent::VaultSign(
                VaultSignEvent::Unavailable(UNAVAILABLE.to_string()),
            )),
            NetEffect::SignDeletePlan(_) => {
                Event::Net(NetEvent::DeletePlanSigned(Err(UNAVAILABLE.to_string())))
            }
            NetEffect::SignCountRelay(_) => {
                Event::Net(NetEvent::CountRelaySigned(Err(UNAVAILABLE.to_string())))
            }
            NetEffect::SnapshotSign(_) => Event::Net(NetEvent::SnapshotSign(
                SnapshotSignEvent::Unavailable(UNAVAILABLE.to_string()),
            )),
            NetEffect::StatementSign(_) => Event::Net(NetEvent::StatementSign(
                StatementSignEvent::Unavailable(UNAVAILABLE.to_string()),
            )),
            NetEffect::GrantSign(_) => Event::Net(NetEvent::GrantSign(None)),
            NetEffect::DelegationSign(_) => Event::Net(NetEvent::DelegationSign(None)),
            NetEffect::CursorSign(_) => Event::Net(NetEvent::CursorSigned(None)),
            NetEffect::ExecutionSign(_) => Event::Net(NetEvent::ExecutionSign(
                ExecutionSignEvent::Unavailable(UNAVAILABLE.to_string()),
            )),
            NetEffect::JobControl(_) => {
                Event::Net(NetEvent::JobControl(JobControlEvent::Unavailable(
                    "job owner unavailable: network handle unavailable".to_string(),
                )))
            }
            _ => Event::Net(NetEvent::Error(NetError::ChannelClosed)),
        }
    }
}

/// Lists one key range through the outbound backend, signing with the net handle's key.
pub(super) async fn dispatch_listing(listing: RangeListing, context: &DriverContext) -> Event {
    let signer = NodeSigner(context.net_handle.as_ref());
    let answer = list_range(member_clients(context), listing, &signer).await;
    Event::Outbound(OutboundEvent::RangeListed(Box::new(answer)))
}

/// Sends one request to another member through the outbound backend.
pub(super) async fn dispatch_fetch(request: MemberFetch, context: &DriverContext) -> Event {
    let seal = Arc::new(NodeSeal(context.net_handle.clone()));
    let answer = fetch_member(member_clients(context), request, seal).await;
    Event::Outbound(OutboundEvent::MemberAnswered(Box::new(answer)))
}

/// The member clients of the outbound backend, or the default ones without that backend.
fn member_clients(context: &DriverContext) -> &MemberClients {
    (context.outbound_handle.as_ref()).map_or_else(|| &*MEMBERS, OutboundHandle::members)
}

/// Records, sends or keeps one heartbeat with the net handle; a send is cut off after
/// [`HEARTBEAT_IO_TIMEOUT`].
pub(super) async fn dispatch_heartbeat(effect: HeartbeatEffect, context: &DriverContext) -> Event {
    let Some(net_handle) = context.net_handle.as_ref() else {
        return Event::Net(NetEvent::Error(NetError::ChannelClosed));
    };
    let event = match effect {
        HeartbeatEffect::Record(heartbeat) => {
            net_handle.record_own_heartbeat(*heartbeat);
            HeartbeatEvent::Peers(net_handle.realm_peers().await)
        }
        HeartbeatEffect::Push { peer, frame } => {
            match timeout(HEARTBEAT_IO_TIMEOUT, push_frame(net_handle, peer, &frame)).await {
                Ok(Ok(())) => HeartbeatEvent::Pushed,
                Ok(Err(error)) => HeartbeatEvent::PushFailed(error),
                Err(_) => HeartbeatEvent::PushFailed("timed out".to_string()),
            }
        }
        HeartbeatEffect::Store { peer, heartbeat } => {
            HeartbeatEvent::Stored(net_handle.record_heartbeat(peer, *heartbeat))
        }
        HeartbeatEffect::Avoid { holder, now_ms } => {
            net_handle.avoided_holders().avoid(holder, now_ms);
            HeartbeatEvent::Avoided
        }
        HeartbeatEffect::Holders { holders, now_ms } => {
            let avoid_list = net_handle.avoided_holders();
            let avoided = (holders.iter())
                .filter(|holder| avoid_list.avoided(holder, now_ms))
                .copied()
                .collect();
            let held = (net_handle.held_heartbeats().into_iter())
                .filter(|held| holders.contains(&held.node_id))
                .collect();
            HeartbeatEvent::Holders(Box::new(HolderFacts {
                local: net_handle.node_id(),
                realm_id: *net_handle.realm_id(),
                held,
                avoided,
            }))
        }
    };
    Event::Net(NetEvent::Heartbeat(event))
}

/// Refreshes a peer's last-contact time where the net handle keeps it.
pub(super) fn note_contact(peer: NodeId, context: &DriverContext) -> Event {
    if let Some(net) = &context.net_handle {
        net.peer_contacts()
            .note(peer, aruna_clock::unix_timestamp_millis());
    }
    Event::Net(NetEvent::PeerContact)
}

/// Signs the delegation of a range listing with this node's key.
struct NodeSigner<'a>(Option<&'a NetHandle>);

impl ListingSigner for NodeSigner<'_> {
    fn sign(&self, delegation: Delegation) -> Option<SignedDelegation> {
        let bytes = delegation.signing_bytes().ok()?;
        Some(SignedDelegation {
            signature: self.0?.sign(&bytes),
            delegation,
        })
    }
}

/// Seals the trailer of a framed member body with the net handle's key.
struct NodeSeal(Option<NetHandle>);

impl TrailerSeal for NodeSeal {
    fn seal(&self, trailer: &BodyTrailer, nonce: &[u8; 16]) -> Option<Vec<u8>> {
        let signature = self.0.as_ref()?.sign(&trailer.signing_bytes(nonce));
        Some(trailer.encode(&signature).ok()?.to_vec())
    }
}

/// Carries out a change of this node's watch metrics or watch interest, or reads the holders it
/// matches; without a net handle only the suppression is logged.
fn record_watch(effect: NetEffect, net_handle: Option<&NetHandle>) -> Result<Event, NetEffect> {
    match effect {
        NetEffect::RecordSuppression(reason) => {
            if let Some(net_handle) = net_handle {
                let metrics = net_handle.notification_watch_metrics();
                metrics.record_delivery_suppression(reason);
            }
            warn!(
                parent: None,
                reason = reason.as_str(),
                "Notification watch delivery suppressed"
            );
        }
        NetEffect::RegisterInterest {
            watch_id,
            realm_id,
            holder,
            entry,
        } => {
            if let Some(net_handle) = net_handle {
                net_handle.register_local_interest(watch_id, realm_id, holder, *entry);
            }
        }
        NetEffect::RetractInterest(watch_id) => {
            if let Some(net_handle) = net_handle {
                net_handle.retract_local_interest(watch_id);
            }
        }
        NetEffect::ReplaceInterest(table) => {
            if let Some(net_handle) = net_handle {
                net_handle.replace_watch_interest(*table);
            }
        }
        NetEffect::UpdateRealmInterest { realm_id, nodes } => {
            if let Some(net_handle) = net_handle {
                match nodes {
                    Some(nodes) => net_handle.update_realm_interest(realm_id, nodes),
                    None => net_handle.clear_realm_interest(realm_id),
                }
            }
        }
        NetEffect::WatchHolders {
            realm_id,
            path,
            kind,
        } => {
            let holders = net_handle.map(|net_handle| {
                let interest = net_handle.watch_interest_snapshot();
                let holders = (!interest.is_unknown(realm_id))
                    .then(|| interest.matching_nodes(realm_id, &path, kind));
                (net_handle.node_id(), holders)
            });
            return Ok(Event::Net(NetEvent::WatchHolders(holders)));
        }
        other => return Err(other),
    }
    Ok(Event::Net(NetEvent::Recorded))
}

/// Runs the topic peer effects through the handle; hands any other effect back.
async fn set_topic_peers(effect: NetEffect, context: &DriverContext) -> Result<Event, NetEffect> {
    let Some(net) = &context.net_handle else {
        return match effect {
            NetEffect::MissingTopicPeers { .. } => Ok(Event::Net(NetEvent::MissingTopicPeers(
                Err("no network".to_string()),
            ))),
            NetEffect::EnsureTopics { .. }
            | NetEffect::AllowTopicPeers { .. }
            | NetEffect::SyncTopic { .. } => Ok(Event::Net(NetEvent::TopicPeers(Err(
                TopicPeerError::NoNetwork,
            )))),
            other => Err(other),
        };
    };
    let result = match effect {
        NetEffect::EnsureTopics { topics, peers } => net.ensure_sync_topics(&topics, peers).await,
        NetEffect::AllowTopicPeers { topics, peers } => net.allow_topic_peers(&topics, peers).await,
        NetEffect::SyncTopic { topic, peers } => net.sync_topic_peers(topic, peers).await,
        NetEffect::MissingTopicPeers { topic, peers } => {
            let missing = missing_peers(net, topic, peers);
            return Ok(Event::Net(NetEvent::MissingTopicPeers(missing)));
        }
        other => return Err(other),
    };
    let result = result.map_err(|error| TopicPeerError::Failed(error.to_string()));
    Ok(Event::Net(NetEvent::TopicPeers(result)))
}

/// The peers of `peers` that are not members of `topic`, or `None` without its state here.
fn missing_peers(
    net: &NetHandle,
    topic: irokle::TopicId,
    peers: Vec<NodeId>,
) -> Result<Option<Vec<NodeId>>, String> {
    let sync_node = net.document_sync_node();
    let state = irokle::Storage::topic_state(sync_node.storage(), &topic)
        .map_err(|error| error.to_string())?;
    Ok(state.map(|state| {
        (peers.into_iter())
            .filter(|peer| {
                let member = irokle::PeerId::from_bytes(*peer.as_bytes());
                !state.members.contains(&member)
            })
            .collect()
    }))
}

/// Runs one step of the realm config catch-up; the operation decides from the answers.
async fn catch_up(step: CatchUpEffect, context: &DriverContext) -> CatchUpEvent {
    let Some(net) = &context.net_handle else {
        return CatchUpEvent::Failed("no network".to_string());
    };
    match step {
        CatchUpEffect::Round { topic, peer } => match net.catch_up_round(topic, peer).await {
            Ok(Some(target)) => CatchUpEvent::Counted { target },
            Ok(None) => CatchUpEvent::Partial,
            Err(error) => CatchUpEvent::Failed(error.to_string()),
        },
        CatchUpEffect::Applied { topic, targets } => {
            match net.applied_covers(topic, &targets).await {
                Ok(covered) => CatchUpEvent::Applied { covered },
                Err(error) => CatchUpEvent::Failed(error.to_string()),
            }
        }
        CatchUpEffect::Stored { topics } => match net.applied_stored(&topics).await {
            Ok(covered) => CatchUpEvent::Applied { covered },
            Err(error) => CatchUpEvent::Failed(error.to_string()),
        },
    }
}

/// Signs a granted read with this node's key, sends it and opens the holder's answer.
async fn granted_read(
    read: GrantedReadEffect,
    context: &DriverContext,
) -> Result<Box<GrantedBody>, StagingSourceError> {
    let net = (context.net_handle.as_ref()).ok_or(StagingSourceError::HandleMissing)?;
    if read.request.issuer != net.node_id() {
        return Err(StagingSourceError::AccessDenied);
    }
    let bytes = (read.request.signing_bytes())
        .map_err(|error| StagingSourceError::ReadError(error.to_string()))?;
    let holder = read.request.target;
    let signed = SignedRequest {
        signature: net.sign(&bytes),
        request: read.request,
    };
    let wanted = (read.range.as_ref()).map(|range| range.start..range.end);
    let request = NativeReferenceRequest {
        authority: NativeAuthority::Granted(Box::new(signed)),
        bucket: read.bucket,
        key: read.key,
        version_id: read.version_id,
        head: read.head,
        range: read.range,
        disallow_encrypted: read.disallow_encrypted,
        require_bound: false,
    };
    let (response, stream) = send_request(net, holder, request).await?;
    match response {
        NativeReferenceResponse::Content(metadata)
        | NativeReferenceResponse::Described { metadata, .. } => {
            let blob = answered_body(stream, &metadata, (read.head, wanted));
            Ok(Box::new(GrantedBody { metadata, blob }))
        }
        NativeReferenceResponse::Rejected(reject) => Err(reject.into()),
    }
}

/// Signs a delegation with this node's key, sends it and opens the holder's answer.
async fn delegated_read(
    read: DelegatedReadEffect,
    context: &DriverContext,
) -> Result<Box<DelegatedBody>, StagingSourceError> {
    let net = (context.net_handle.as_ref()).ok_or(StagingSourceError::HandleMissing)?;
    let delegation = read.delegation;
    if delegation.issuer != net.node_id() {
        return Err(StagingSourceError::AccessDenied);
    }
    let bytes = (delegation.signing_bytes())
        .map_err(|error| StagingSourceError::ReadError(error.to_string()))?;
    let holder = delegation.target;
    let (bucket, key) = (delegation.bucket.clone(), delegation.key.clone());
    let signed = SignedDelegation {
        signature: net.sign(&bytes),
        delegation,
    };
    let wanted = (read.range.as_ref()).map(|range| range.start..range.end);
    let request = NativeReferenceRequest {
        authority: NativeAuthority::Delegated(Box::new(signed)),
        bucket,
        key,
        version_id: read.version_id,
        head: read.head,
        range: read.range,
        disallow_encrypted: false,
        require_bound: read.require_bound,
    };
    let (response, stream) = send_request(net, holder, request).await?;
    let (metadata, group_id) = match response {
        NativeReferenceResponse::Content(metadata) => (metadata, None),
        NativeReferenceResponse::Described { metadata, group_id } => (metadata, Some(group_id)),
        NativeReferenceResponse::Rejected(reject) => return Err(reject.into()),
    };
    let blob = answered_body(stream, &metadata, (read.head, wanted));
    Ok(Box::new(DelegatedBody {
        metadata,
        group_id,
        blob,
    }))
}

/// The body of an accepted answer; an answer to a head has none.
fn answered_body(
    stream: BiStream,
    metadata: &SourceMetadata,
    (head, range): (bool, Option<std::ops::Range<u64>>),
) -> ByteStream {
    match head {
        true => ByteStream::empty(),
        false => body_stream(stream, metadata, range.as_ref()),
    }
}

/// Signs federation bytes with the key installed on this node's net handle; a node without one
/// answers why it cannot sign.
fn federation_sign(
    bytes: &[u8],
    context: &DriverContext,
) -> Result<aruna_core::federation::FederationSignature, String> {
    let keys = (context.net_handle.as_ref()).and_then(|net| net.federation_keys());
    let keys = keys.ok_or_else(|| "this node holds no federation signing key".to_string())?;
    aruna_core::federation::sign_bytes(bytes, keys).map_err(|error| error.to_string())
}

/// Opens a sealed repository token with this node's credential key; `None` without a network.
fn open_credential(
    open: &CredentialOpen,
    context: &DriverContext,
) -> Option<Result<Secret, String>> {
    let key = context.net_handle.as_ref()?.credential_encryption_key();
    let opened = open.open(&key).map_err(|error| error.to_string());
    Some(opened.map(Secret::new))
}

/// A secret of `length` letters and digits from the OS random source.
fn draw_secret(length: usize) -> Secret {
    let drawn = rng()
        .sample_iter(&Alphanumeric)
        .take(length)
        .map(char::from);
    Secret::new(drawn.collect::<String>())
}

/// Rebuilds the peer set from the realm config a reconcile just applied.
async fn reload_peers(context: &DriverContext) -> DocumentNetEvent {
    let Some(net_handle) = &context.net_handle else {
        return DocumentNetEvent::Error {
            target: None,
            error: "net handle unavailable".to_string(),
        };
    };
    match Box::pin(net_handle.reload_realm_peers()).await {
        Ok(_) => DocumentNetEvent::RealmPeersReloaded,
        Err(error) => DocumentNetEvent::Error {
            target: None,
            error: error.to_string(),
        },
    }
}

/// Targets a publication without a net handle still reports: exactly the
/// documents the operation selected. Kept pure so the reduced-capability
/// outcome is testable.
fn publication_targets(documents: &[DocumentSyncPublish]) -> Vec<DocumentTarget> {
    documents
        .iter()
        .map(|document| document.target().clone())
        .collect()
}

async fn push_frame(net_handle: &NetHandle, peer: NodeId, frame: &[u8]) -> Result<(), String> {
    let mut stream = net_handle
        .open_stream(peer, Alpn::Heartbeat)
        .await
        .map_err(|error| error.to_string())?;
    stream
        .0
        .write_all(frame)
        .await
        .map_err(|error| error.to_string())?;
    stream.0.finish().map_err(|error| error.to_string())
}

#[cfg(test)]
mod pure_tests {
    use super::publication_targets;
    use aruna_core::document::{
        DocumentChange, DocumentChangeKind, DocumentSyncPublish, DocumentSyncRevision,
        DocumentTarget,
    };
    use aruna_core::structs::placement::record::PlacementRef;
    use aruna_core::types::GroupId;
    use ulid::Ulid;

    #[test]
    fn publication_targets_reported() {
        let group_id = GroupId::from_bytes([8u8; 16]);
        let target = DocumentTarget::Group { group_id };
        let publish = DocumentSyncPublish::Delete {
            event_id: Ulid::from_parts(1, 1),
            target: target.clone(),
            change: DocumentChange {
                base: None,
                current: DocumentSyncRevision {
                    generation: 1,
                    event_id: Ulid::from_parts(2, 2),
                    actor: iroh::SecretKey::from_bytes(&[2u8; 32]).public(),
                    updated_at_ms: 0,
                },
                kind: DocumentChangeKind::Delete,
                placement: PlacementRef::NIL,
            },
            allow_genesis: false,
        };

        assert_eq!(publication_targets(&[publish]), vec![target]);
        assert!(publication_targets(&[]).is_empty());
    }
}
