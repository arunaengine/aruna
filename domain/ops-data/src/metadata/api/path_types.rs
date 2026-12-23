//! Holds the path lookup types and picks the winner among the claims of a path.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    AuthContext, GroupId, HashSet, MetaResourceId, MetadataApiError, MetadataPathCandidate,
    MetadataPathWinner, MetadataRegistryRecord, NodeId, QUERY_MAX_NODES, Ulid, peer_rank,
    select_top_peers,
};
use aruna_core::structs::path_claim::resolve_path_claim;

#[derive(Debug, Clone, PartialEq)]
pub struct MetadataLookupRequest {
    pub group_id: GroupId,
    pub document_path: String,
    pub auth: Option<AuthContext>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetadataLookupResult {
    pub winner: MetadataPathWinner,
    pub conflicts: Vec<Ulid>,
}

pub fn deduplicate_fanout_nodes(nodes: Vec<NodeId>) -> Vec<NodeId> {
    let mut seen = HashSet::with_capacity(nodes.len());
    nodes
        .into_iter()
        .filter(|node_id| seen.insert(*node_id))
        .collect()
}

pub(super) fn select_fanout_nodes(
    nodes: &[NodeId],
    local_node_id: NodeId,
    subject: &[u8],
) -> Vec<NodeId> {
    let mut ranked = select_top_peers(
        nodes
            .iter()
            .copied()
            .filter(|node_id| *node_id != local_node_id),
        subject,
        QUERY_MAX_NODES,
        |_| {},
    );
    if ranked.len() < QUERY_MAX_NODES {
        ranked.push(local_node_id);
    } else if !ranked.is_empty() {
        ranked.pop();
        ranked.push(local_node_id);
    }
    ranked.sort_unstable_by(|left, right| {
        peer_rank(subject, *left)
            .cmp(&peer_rank(subject, *right))
            .then_with(|| left.as_bytes().cmp(right.as_bytes()))
    });
    ranked
}

pub(super) fn reduce_path_candidates(
    candidates: Vec<MetadataPathCandidate>,
) -> Result<MetadataLookupResult, MetadataApiError> {
    let claims = candidates
        .iter()
        .map(|candidate| candidate.claim.clone())
        .collect::<Vec<_>>();
    let resolution = resolve_path_claim(&claims).ok_or(MetadataApiError::NotFound)?;
    let winner = candidates
        .iter()
        .filter(|candidate| candidate.claim == resolution.winner)
        .find_map(|candidate| candidate.record.clone())
        .ok_or(MetadataApiError::NotFound)?;
    let winner = sanitize_path_winner(winner)?;
    let conflicts = resolution
        .conflicts
        .iter()
        .filter_map(|claim| {
            candidates
                .iter()
                .filter(|candidate| candidate.claim == *claim)
                .find_map(|candidate| candidate.record.as_ref())
                .map(|record| record.document_id)
        })
        .collect::<Vec<_>>();
    Ok(MetadataLookupResult { winner, conflicts })
}

pub(super) fn sanitize_path_winner(
    record: MetadataRegistryRecord,
) -> Result<MetadataPathWinner, MetadataApiError> {
    MetaResourceId::from_bytes(record.document_id.to_bytes())
        .map_err(|_| MetadataApiError::ServiceUnavailable)?;
    if record.graph_iri != MetadataRegistryRecord::graph_iri_for(record.document_id)
        || record.permission_path
            != MetadataRegistryRecord::permission_path_for(
                &record.realm_id,
                record.group_id,
                &record.document_path,
                record.document_id,
            )
    {
        return Err(MetadataApiError::ServiceUnavailable);
    }
    Ok(MetadataPathWinner {
        realm_id: record.realm_id,
        group_id: record.group_id,
        document_id: record.document_id,
        document_path: record.document_path,
        graph_iri: record.graph_iri,
        public: record.public,
        replicas: record.holder_node_ids.len(),
        created_at_ms: record.created_at_ms,
        updated_at_ms: record.updated_at_ms,
    })
}
