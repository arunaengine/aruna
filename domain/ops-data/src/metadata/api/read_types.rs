//! Holds the metadata query and reference request and result types.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub use aruna_core::metadata::api::{MetadataReferenceEntry, MetadataReferencesExecution};

use super::hidden_token;
use super::{AuthContext, MetadataFanoutStats, MetadataQueryResults, NodeId, Permission, Ulid};

/// The canonical `metadata.read` policy request for one record path and caller,
/// shared by the single-record and bulk visibility seams.
pub fn metadata_read_request(
    permission_path: &str,
    auth: Option<&AuthContext>,
) -> aruna_core::request_policy::PolicyRequest {
    aruna_core::request_policy::policy_request_with(
        permission_path,
        &Permission::READ,
        auth,
        aruna_core::request_policy::PolicyRequestExtras::operation("metadata.read"),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiQueryMode {
    Local,
    Distributed,
}

#[derive(Clone, PartialEq)]
pub struct DocumentQueryRequest {
    pub document_id: Ulid,
    pub auth: Option<AuthContext>,
    pub bearer_token: Option<String>,
    pub query: String,
    pub mode: Option<ApiQueryMode>,
    pub allow_partial: bool,
}

/// Shows whether a bearer is forwarded, never its value.
impl std::fmt::Debug for DocumentQueryRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DocumentQueryRequest")
            .field("document_id", &self.document_id)
            .field("auth", &self.auth)
            .field("bearer_token", &hidden_token(&self.bearer_token))
            .field("query", &self.query)
            .field("mode", &self.mode)
            .field("allow_partial", &self.allow_partial)
            .finish()
    }
}

#[derive(Clone)]
pub struct MetadataQueryRequest {
    pub auth: Option<AuthContext>,
    pub bearer_token: Option<String>,
    pub graph_iris: Option<Vec<String>>,
    pub query: String,
    pub mode: Option<ApiQueryMode>,
    pub target_nodes: Option<Vec<NodeId>>,
    pub allow_partial: bool,
}

/// Shows whether a bearer is forwarded, never its value.
impl std::fmt::Debug for MetadataQueryRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MetadataQueryRequest")
            .field("auth", &self.auth)
            .field("bearer_token", &hidden_token(&self.bearer_token))
            .field("graph_iris", &self.graph_iris)
            .field("query", &self.query)
            .field("mode", &self.mode)
            .field("target_nodes", &self.target_nodes)
            .field("allow_partial", &self.allow_partial)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetadataQueryExecution {
    pub results: MetadataQueryResults,
    pub fanout_stats: MetadataFanoutStats,
}

#[derive(Clone, PartialEq)]
pub struct MetadataReferencesRequest {
    pub auth: Option<AuthContext>,
    /// The caller's token, which other nodes check themselves.
    pub bearer_token: Option<String>,
    pub iri: String,
    pub predicate: Option<String>,
    pub limit: Option<usize>,
    pub resolve: bool,
    /// Documents after this id; pass the previous page's `next_after`.
    pub after: Option<Ulid>,
}

/// Shows whether a bearer is forwarded, never its value.
impl std::fmt::Debug for MetadataReferencesRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MetadataReferencesRequest")
            .field("auth", &self.auth)
            .field("bearer_token", &hidden_token(&self.bearer_token))
            .field("iri", &self.iri)
            .field("predicate", &self.predicate)
            .field("limit", &self.limit)
            .field("resolve", &self.resolve)
            .field("after", &self.after)
            .finish()
    }
}
