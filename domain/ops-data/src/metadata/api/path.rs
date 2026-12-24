//! Resolves metadata paths by merging the claims the holders of every document shard know.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::operation::{Operation, boxed_suboperation};
use aruna_core::placement::cover::ShardSet;
use aruna_core::structured_id::StructuredId;

use super::access::{ReadAccess, ReadAccessOperation};
use super::fanout_types::{MetadataFanoutOperation, MetadataFanoutScope};
use super::node_fanout::{
    FanoutParts, NodeAsk, NodeCalls, NodeFanoutOperation, NodePart, child_part, peer_answer,
    peer_request,
};
use super::path_types::{MetadataLookupRequest, MetadataLookupResult, reduce_path_candidates};
use super::{
    AuthContext, AuthToken, DISTRIBUTED_QUERY_DEADLINE, GroupId, HashSet, MetaResourceId,
    MetadataApiError, MetadataPathCandidate, MetadataPathResolution, MetadataReadError,
    MetadataRegistryRecord, MetadataTransportMessage, NodeId, PathClaimRecord, QUERY_MAX_NODES,
    RealmConfigDocument, RealmId, meta_bucket_subject, select_top_peers,
};
use crate::metadata::create_document::resolve_metadata_id;
use crate::metadata::live_records::LiveRecordsError;
use crate::metadata::path_claims::PathClaimsOperation;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::forward::fetch::{
    Answer, Budget, FetchError, Fetched, HolderFetchOperation, HolderRecord,
};

type Candidates = Vec<MetadataPathCandidate>;

/// Resolves a group path to its winning document: on a node without a network from its own claims,
/// on a device through a ranked peer, else from the claims of every document shard. A shard no
/// holder answered for could hide the winner, so the lookup is unavailable without it.
#[derive(Debug, PartialEq)]
pub struct LookupPathOperation {
    realm_id: RealmId,
    request: MetadataLookupRequest,
    auth_token: Option<AuthToken>,
    local_node: Option<NodeId>,
    normalized: String,
    stage: LookupStage,
    config: Option<RealmConfigDocument>,
}

#[derive(Debug, PartialEq)]
enum LookupStage {
    Local,
    Config,
    Forward,
    Holders,
}

impl Operation for LookupPathOperation {
    type Output = MetadataLookupResult;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<MetadataLookupResult>, MetadataApiError> {
        if self.normalized.is_empty() {
            return Err(MetadataApiError::BadRequest);
        }
        if self.local_node.is_none() {
            self.stage = LookupStage::Local;
            let path = (self.request.group_id, self.normalized.as_str());
            let auth = self.request.auth.clone();
            let local = LocalPathOperation::new(self.realm_id, path, auth, None);
            return Ok(Next::Call(IoCall::child(local)));
        }
        self.stage = LookupStage::Config;
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(
            self.realm_id,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<MetadataLookupResult>, MetadataApiError> {
        match self.stage {
            LookupStage::Local => {
                let candidates = result.child::<Candidates, MetadataApiError>()??;
                Ok(Next::Done(reduce_path_candidates(candidates)?))
            }
            LookupStage::Config => {
                let config = result.child::<RealmConfigDocument, GetConfigError>()?;
                let config = config.map_err(|_| MetadataApiError::ServiceUnavailable)?;
                let local_node = self
                    .local_node
                    .ok_or(MetadataApiError::ServiceUnavailable)?;
                self.configured(config, local_node)
            }
            LookupStage::Forward => {
                let answer = result.child::<Fetched<PeerResolution>, FetchError>()?;
                Ok(Next::Done(self.forwarded(answer)?))
            }
            LookupStage::Holders => {
                let (parts, _) = result.child::<FanoutParts<Candidates>, MetadataApiError>()??;
                Ok(Next::Done(self.merged(parts)?))
            }
        }
    }
}

impl LookupPathOperation {
    pub fn new(
        realm_id: RealmId,
        request: MetadataLookupRequest,
        auth_token: Option<AuthToken>,
        local_node: Option<NodeId>,
    ) -> Self {
        let normalized = MetadataRegistryRecord::normalize_document_path(&request.document_path);
        Self {
            realm_id,
            request,
            auth_token,
            local_node,
            normalized,
            stage: LookupStage::Local,
            config: None,
        }
    }

    fn configured(
        &mut self,
        config: RealmConfigDocument,
        local_node: NodeId,
    ) -> Result<Next<MetadataLookupResult>, MetadataApiError> {
        let trusted_origin = (config.nodes.iter())
            .any(|node| node.node_id == local_node.to_string() && node.kind.is_sync_eligible());
        if !trusted_origin {
            return self.forward(&config, local_node);
        }
        let group_id = self.request.group_id;
        let calls = PathCalls {
            realm_id: self.realm_id,
            auth: self.request.auth.clone(),
            auth_token: (self.auth_token.clone())
                .or_else(|| self.request.auth.clone().map(AuthToken::internal)),
            group_id,
            path: self.normalized.clone(),
        };
        let scope = MetadataFanoutScope::new(None, None, false).over_shards(Some(group_id));
        let node = (self.realm_id, local_node);
        let fanout = NodeFanoutOperation::new(node, scope, MetadataFanoutOperation::Path, calls);
        self.config = Some(config);
        self.stage = LookupStage::Holders;
        Ok(Next::Call(IoCall::child(fanout)))
    }

    /// Asks the ranked sync nodes one after another until one resolved the path.
    fn forward(
        &mut self,
        config: &RealmConfigDocument,
        local_node: NodeId,
    ) -> Result<Next<MetadataLookupResult>, MetadataApiError> {
        if self.request.auth.is_some() && self.auth_token.is_none() {
            return Err(MetadataApiError::Unauthorized);
        }
        let group_id = self.request.group_id;
        let mut subject = meta_bucket_subject(self.realm_id, group_id, &self.normalized);
        subject.extend_from_slice(local_node.as_bytes());
        let peers = (config.nodes.iter())
            .filter(|node| node.kind.is_sync_eligible())
            .filter_map(|node| node.node_id.parse::<NodeId>().ok())
            .filter(|peer| *peer != local_node);
        let peers = select_top_peers(peers, &subject, QUERY_MAX_NODES, |_| {});
        if peers.is_empty() {
            return Err(MetadataApiError::ServiceUnavailable);
        }
        let message = MetadataTransportMessage::ForwardPathResolution {
            auth_token: self.auth_token.clone(),
            group_id,
            document_path: self.request.document_path.clone(),
        };
        self.stage = LookupStage::Forward;
        let fetch = HolderFetchOperation::<PeerResolution>::new(
            &peers,
            &message,
            DISTRIBUTED_QUERY_DEADLINE,
            Budget::Split,
        );
        Ok(Next::Call(IoCall::child(fetch)))
    }

    fn forwarded(
        &self,
        answer: Result<Fetched<PeerResolution>, FetchError>,
    ) -> Result<MetadataLookupResult, MetadataApiError> {
        let Ok(Fetched::Found { value, .. }) = answer else {
            return Err(MetadataApiError::ServiceUnavailable);
        };
        let result = value.0.map_err(|error| match error {
            MetadataReadError::Unauthorized => MetadataApiError::Unauthorized,
            MetadataReadError::Forbidden => MetadataApiError::Forbidden,
            MetadataReadError::NotFound => MetadataApiError::NotFound,
            MetadataReadError::Unavailable
            | MetadataReadError::TooLarge
            | MetadataReadError::Refused => MetadataApiError::ServiceUnavailable,
        })?;
        let (group_id, path) = (self.request.group_id, &self.request.document_path);
        validate_path_resolution(self.realm_id, group_id, path, &result)?;
        Ok(MetadataLookupResult {
            winner: result.winner,
            conflicts: result.conflicts,
        })
    }

    fn merged(
        &mut self,
        parts: Vec<(NodeId, Candidates)>,
    ) -> Result<MetadataLookupResult, MetadataApiError> {
        let config = self
            .config
            .take()
            .ok_or(MetadataApiError::ServiceUnavailable)?;
        let mut candidates: Candidates = parts.into_iter().flat_map(|(_, part)| part).collect();
        for candidate in &candidates {
            let (realm_id, group_id) = (self.realm_id, self.request.group_id);
            validate_path_candidate(&config, realm_id, group_id, &self.normalized, candidate)?;
        }
        sort_candidates(&mut candidates);
        if (candidates.windows(2))
            .any(|pair| pair[0].claim.document_id == pair[1].claim.document_id)
        {
            return Err(MetadataApiError::ServiceUnavailable);
        }
        reduce_path_candidates(candidates)
    }
}

/// A peer's verdict on a forwarded path; only an unavailable peer leaves it to the next one.
#[derive(Debug, PartialEq)]
struct PeerResolution(Result<MetadataPathResolution, MetadataReadError>);

impl HolderRecord for PeerResolution {
    const LABEL: &'static str = "path";

    fn read(message: MetadataTransportMessage) -> Answer<Self> {
        match message {
            MetadataTransportMessage::ForwardedPathResolution { result } => match result {
                Err(MetadataReadError::Unavailable) => Answer::Skip,
                result => Answer::Found(Self(result.map(|resolution| *resolution))),
            },
            _ => Answer::Skip,
        }
    }
}

/// How a path lookup asks each node for the claims of its shards.
#[derive(Debug, PartialEq)]
struct PathCalls {
    realm_id: RealmId,
    auth: Option<AuthContext>,
    auth_token: Option<AuthToken>,
    group_id: GroupId,
    path: String,
}

impl NodeCalls for PathCalls {
    type Part = Candidates;

    fn local(&self, ask: &NodeAsk) -> Effect {
        let path = (self.group_id, self.path.as_str());
        let (auth, shards) = (self.auth.clone(), ask.shards.clone());
        let local = LocalPathOperation::new(self.realm_id, path, auth, shards);
        Effect::SubOperation(boxed_suboperation(local, |result| {
            Event::Child(ChildOutcome::new(result))
        }))
    }

    fn remote(&self, ask: &NodeAsk, timeout: Duration) -> Effect {
        let message = MetadataTransportMessage::ForwardPathLookup {
            auth_token: self.auth_token.clone(),
            group_id: self.group_id,
            document_path: self.path.clone(),
        };
        peer_request(ask, &message, timeout)
    }

    fn read(
        &self,
        node: NodeId,
        local: bool,
        event: Event,
    ) -> Result<NodePart<Candidates>, MetadataReadError> {
        if local {
            return child_part::<Candidates, MetadataApiError>(event);
        }
        match peer_answer(node, event)? {
            (MetadataTransportMessage::ForwardedPathLookup { result }, refused) => {
                Ok((result?, refused))
            }
            _ => Err(MetadataReadError::Unavailable),
        }
    }
}

/// The claims of one group path this node holds, in claim order, each with its record when the
/// caller may read it. With `shards` only the claims of documents in them count.
#[derive(Debug, PartialEq)]
pub struct LocalPathOperation {
    realm_id: RealmId,
    group_id: GroupId,
    document_path: String,
    auth: Option<AuthContext>,
    shards: Option<ShardSet>,
    stage: LocalStage,
    records: Vec<MetadataRegistryRecord>,
}

#[derive(Debug, PartialEq)]
enum LocalStage {
    Claims,
    Access,
}

impl Operation for LocalPathOperation {
    type Output = Candidates;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<Candidates>, MetadataApiError> {
        let claims = PathClaimsOperation::new(self.group_id, &self.document_path);
        Ok(Next::Call(IoCall::child(claims)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Candidates>, MetadataApiError> {
        match self.stage {
            LocalStage::Claims => {
                let records =
                    result.child::<Option<Vec<MetadataRegistryRecord>>, LiveRecordsError>()??;
                // Without all claims the winner could be missing, so another holder has to tell.
                let mut records = records.ok_or(MetadataApiError::ServiceUnavailable)?;
                records.retain(|record| {
                    record.realm_id == self.realm_id
                        && (self.shards.as_ref())
                            .is_none_or(|shards| shards.contains(&record.placement))
                });
                self.records = records;
                self.access()
            }
            LocalStage::Access => {
                let access = result.child::<ReadAccess, MetadataApiError>()??;
                Ok(Next::Done(self.candidates(&access)?))
            }
        }
    }
}

impl LocalPathOperation {
    pub fn new(
        realm_id: RealmId,
        (group_id, document_path): (GroupId, &str),
        auth: Option<AuthContext>,
        shards: Option<ShardSet>,
    ) -> Self {
        Self {
            realm_id,
            group_id,
            document_path: document_path.to_string(),
            auth,
            shards,
            stage: LocalStage::Claims,
            records: Vec::new(),
        }
    }

    fn access(&mut self) -> Result<Next<Candidates>, MetadataApiError> {
        self.stage = LocalStage::Access;
        let access = ReadAccessOperation::new(self.realm_id, self.auth.clone(), &self.records);
        Ok(Next::Call(IoCall::child(access)))
    }

    fn candidates(&mut self, access: &ReadAccess) -> Result<Candidates, MetadataApiError> {
        let mut candidates = std::mem::take(&mut self.records)
            .into_iter()
            .map(|record| {
                let document_id = MetaResourceId::from_bytes(record.document_id.to_bytes())
                    .map_err(|error| MetadataApiError::Internal(error.to_string()))?;
                let claim = PathClaimRecord {
                    document_id,
                    establishing_event_id: record.establishing_event_id,
                    requested_path: record.document_path.clone(),
                };
                let record = access.shows(&record).then_some(record);
                Ok(MetadataPathCandidate { claim, record })
            })
            .collect::<Result<Candidates, MetadataApiError>>()?;
        sort_candidates(&mut candidates);
        Ok(candidates)
    }
}

fn sort_candidates(candidates: &mut Candidates) {
    candidates.sort_by_key(|candidate| {
        let claim = &candidate.claim;
        (claim.document_id, claim.establishing_event_id)
    });
}

pub(super) fn validate_path_resolution(
    realm_id: RealmId,
    group_id: GroupId,
    document_path: &str,
    resolution: &MetadataPathResolution,
) -> Result<(), MetadataApiError> {
    let normalized = MetadataRegistryRecord::normalize_document_path(document_path);
    let winner_id = MetaResourceId::from_bytes(resolution.winner.document_id.to_bytes())
        .map_err(|_| MetadataApiError::ServiceUnavailable)?;
    if resolution.winner.realm_id != realm_id
        || resolution.winner.group_id != group_id
        || resolution.winner.document_path != normalized
        || resolution.winner.graph_iri
            != MetadataRegistryRecord::graph_iri_for(resolution.winner.document_id)
    {
        return Err(MetadataApiError::ServiceUnavailable);
    }
    let mut seen = HashSet::from([winner_id]);
    for conflict in &resolution.conflicts {
        let conflict = MetaResourceId::from_bytes(conflict.to_bytes())
            .map_err(|_| MetadataApiError::ServiceUnavailable)?;
        if !seen.insert(conflict) {
            return Err(MetadataApiError::ServiceUnavailable);
        }
    }
    Ok(())
}

pub(super) fn validate_path_candidate(
    config: &RealmConfigDocument,
    realm_id: RealmId,
    group_id: GroupId,
    document_path: &str,
    candidate: &MetadataPathCandidate,
) -> Result<(), MetadataApiError> {
    if candidate.claim.requested_path != document_path {
        return Err(MetadataApiError::ServiceUnavailable);
    }
    let document_id = candidate.claim.document_id.as_ulid();
    let placement = resolve_metadata_id(config, realm_id, Some(group_id), document_id)
        .map_err(|_| MetadataApiError::ServiceUnavailable)?;
    if let Some(record) = candidate.record.as_ref()
        && (record.realm_id != realm_id
            || record.group_id != group_id
            || record.document_id != candidate.claim.document_id.as_ulid()
            || record.establishing_event_id != candidate.claim.establishing_event_id
            || record.document_path != document_path
            || record.graph_iri != MetadataRegistryRecord::graph_iri_for(record.document_id)
            || record.permission_path
                != MetadataRegistryRecord::permission_path_for(
                    &realm_id,
                    group_id,
                    document_path,
                    record.document_id,
                )
            || record.placement != placement)
    {
        return Err(MetadataApiError::ServiceUnavailable);
    }
    Ok(())
}

#[cfg(test)]
mod call_tests {
    //! Drives the path operations through their children and holder answers without I/O.

    use super::*;
    use crate::metadata::api::access::tests::{access_for, realm};
    use ulid::Ulid;

    fn group() -> GroupId {
        Ulid::from_parts(2, 2)
    }

    fn node(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    // A structured document id carries a placement handle, and handle zero is reserved.
    fn record(document: u64, path: &str) -> MetadataRegistryRecord {
        let document_id = Ulid::from_parts(document, (1 << 60) | 3);
        MetadataRegistryRecord {
            realm_id: realm(),
            group_id: group(),
            document_id,
            document_path: path.to_string(),
            graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
            public: true,
            permission_path: String::new(),
            placement: aruna_core::structs::placement::record::PlacementRef::NIL,
            holder_node_ids: Vec::new(),
            created_at_ms: 1,
            updated_at_ms: 1,
            establishing_event_id: Ulid::from_parts(4, u128::from(document)),
            last_event_id: Ulid::from_parts(5, u128::from(document)),
        }
    }

    fn child<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn request(path: &str, auth: Option<AuthContext>) -> MetadataLookupRequest {
        MetadataLookupRequest {
            group_id: group(),
            document_path: path.to_string(),
            auth,
        }
    }

    #[test]
    fn local_keeps_claims() {
        let mut local = LocalPathOperation::new(realm(), (group(), "datasets/a"), None, None);
        assert!(matches!(local.first(), Ok(Next::Call(IoCall::Child(_)))));
        let claims = vec![record(2, "datasets/a"), record(1, "datasets/a")];
        let turn = local.next(child(Ok::<_, LiveRecordsError>(Some(claims))));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let kept = [record(2, "datasets/a"), record(1, "datasets/a")];
        let access = access_for(&kept, None);
        let Ok(Next::Done(candidates)) = local.next(child(Ok::<_, MetadataApiError>(access)))
        else {
            panic!("expected the candidates");
        };
        let ids = candidates
            .iter()
            .map(|candidate| candidate.claim.document_id.as_ulid());
        assert_eq!(
            ids.collect::<Vec<_>>(),
            vec![kept[1].document_id, kept[0].document_id]
        );
        assert!(
            candidates
                .iter()
                .all(|candidate| candidate.record.is_some())
        );
    }

    // Claims that are not all there could hide the winner, so another holder has to answer.
    #[test]
    fn missing_claims_refuse() {
        let mut local = LocalPathOperation::new(realm(), (group(), "datasets/a"), None, None);
        local.first().unwrap();
        let none = child(Ok::<Option<Vec<MetadataRegistryRecord>>, LiveRecordsError>(
            None,
        ));
        let refused = Err(MetadataApiError::ServiceUnavailable);
        assert_eq!(local.next(none), refused);
    }

    #[test]
    fn empty_path_rejected() {
        let mut lookup = LookupPathOperation::new(realm(), request("/", None), None, Some(node(1)));
        assert_eq!(lookup.first(), Err(MetadataApiError::BadRequest));
    }

    #[test]
    fn local_lookup_resolves() {
        let mut lookup = LookupPathOperation::new(realm(), request("datasets/a", None), None, None);
        assert!(matches!(lookup.first(), Ok(Next::Call(IoCall::Child(_)))));
        let none = child(Ok::<Candidates, MetadataApiError>(Vec::new()));
        assert_eq!(lookup.next(none), Err(MetadataApiError::NotFound));
    }

    #[test]
    fn foreign_origin_forwards() {
        let auth = AuthContext {
            user_id: aruna_core::user::id::UserId::local(Ulid::from_parts(8, 8), realm()),
            realm_id: realm(),
            path_restrictions: None,
            session: None,
        };
        let mut lookup = LookupPathOperation::new(
            realm(),
            request("datasets/a", Some(auth)),
            None,
            Some(node(1)),
        );
        assert!(matches!(lookup.first(), Ok(Next::Call(IoCall::Child(_)))));
        // A node outside the sync set forwards, which needs the caller's own token.
        let config = RealmConfigDocument::default_for_realm(realm(), Vec::new());
        let turn = lookup.next(child(Ok::<_, GetConfigError>(config)));
        assert_eq!(turn, Err(MetadataApiError::Unauthorized));
    }

    // Only an unavailable peer leaves a path to the next one; a miss is the answer.
    #[test]
    fn peer_miss_answers() {
        let read = |error| {
            PeerResolution::read(MetadataTransportMessage::ForwardedPathResolution {
                result: Err(error),
            })
        };
        assert_eq!(read(MetadataReadError::Unavailable), Answer::Skip);
        let missing = MetadataReadError::NotFound;
        assert_eq!(read(missing), Answer::Found(PeerResolution(Err(missing))));
    }

    #[test]
    fn keeps_asked_shards() {
        let shards = Some(ShardSet::default());
        let mut local = LocalPathOperation::new(realm(), (group(), "datasets/a"), None, shards);
        local.first().unwrap();
        let claims = vec![record(1, "datasets/a")];
        local
            .next(child(Ok::<_, LiveRecordsError>(Some(claims))))
            .unwrap();
        assert!(local.records.is_empty());
    }
}
