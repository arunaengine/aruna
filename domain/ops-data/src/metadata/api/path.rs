// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::operation::{Operation, boxed_suboperation};

use super::access::{ReadAccess, ReadAccessOperation};
use super::list::{CandidateScan, CandidatesOperation};
};
use super::{
    AuthContext, AuthToken, DISTRIBUTED_QUERY_DEADLINE, GroupId, HashSet, MetaResourceId,
    MetadataApiError, MetadataPathCandidate, MetadataPathResolution, MetadataReadError,
};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};

type Candidates = Vec<MetadataPathCandidate>;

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
            self.stage = LookupStage::Local;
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
            }
            LookupStage::Holders => {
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
        }
        self.config = Some(config);
        self.stage = LookupStage::Holders;
    }

    fn forward(
        &mut self,
        config: &RealmConfigDocument,
        local_node: NodeId,
    ) -> Result<Next<MetadataLookupResult>, MetadataApiError> {
        if self.request.auth.is_some() && self.auth_token.is_none() {
            return Err(MetadataApiError::Unauthorized);
        }
        let group_id = self.request.group_id;
        if peers.is_empty() {
            return Err(MetadataApiError::ServiceUnavailable);
        }
        self.stage = LookupStage::Forward;
    }

    fn forwarded(
        &self,
    ) -> Result<MetadataLookupResult, MetadataApiError> {
            }
    }

    fn merged(
        &mut self,
    ) -> Result<MetadataLookupResult, MetadataApiError> {
        let config = self
            .config
            .take()
            .ok_or(MetadataApiError::ServiceUnavailable)?;
        }
            return Err(MetadataApiError::ServiceUnavailable);
        }
        reduce_path_candidates(candidates)
    }
}

/// The claims of one group path this node holds, in claim order, each with its record when the
#[derive(Debug, PartialEq)]
pub struct LocalPathOperation {
    realm_id: RealmId,
    group_id: GroupId,
    document_path: String,
    auth: Option<AuthContext>,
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
        let scan = CandidateScan::Claims {
            realm_id: self.realm_id,
        };
        let claims = CandidatesOperation::new(Some(self.group_id), scan);
        Ok(Next::Call(IoCall::child(claims)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Candidates>, MetadataApiError> {
        match self.stage {
            LocalStage::Claims => {
                let mut records =
                    result.child::<Vec<MetadataRegistryRecord>, MetadataApiError>()??;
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
    ) -> Self {
        Self {
            realm_id,
            group_id,
            document_path: document_path.to_string(),
            auth,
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
        Ok(candidates)
    }
}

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
    if candidate.claim.requested_path != document_path {
        return Err(MetadataApiError::ServiceUnavailable);
    }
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
    {
        return Err(MetadataApiError::ServiceUnavailable);
    }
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
        let claims = vec![
            record(2, "datasets/a"),
            record(1, "datasets/a"),
            record(3, "datasets/b"),
        ];
        let turn = local.next(child(Ok::<_, MetadataApiError>(claims)));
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

    #[test]
    fn empty_path_rejected() {
        let mut lookup = LookupPathOperation::new(realm(), request("/", None), None, Some(node(1)));
        assert_eq!(lookup.first(), Err(MetadataApiError::BadRequest));
    }

    #[test]
    fn local_lookup_resolves() {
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

    #[test]
    }

    #[test]
    }
}
