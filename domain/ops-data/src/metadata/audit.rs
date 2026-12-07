//! Reads the metadata audit trail for a group, one page at a time.
//! Audit rows are node-local, so pages from each eligible realm node are merged by storage key.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::time::Duration;

use aruna_core::audit::{
    AUDIT_KEY_BYTES, AuditPageBatch, AuditPageEntry, AuditPageRequest, AuditPageResponse,
    MAX_AUDIT_PEERS, MAX_AUDIT_RECORDS, validate_page,
};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::cursor;
use aruna_core::effects::{Effect, EffectGroup, GroupForm, IterStart, NetEffect, StorageEffect};
use aruna_core::events::{Event, GroupEvent, GroupResult, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::METADATA_AUDIT_KEYSPACE;
use aruna_core::metadata::AuthToken;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::metadata_registry::MetadataAuditRecord;
use aruna_core::types::{GroupId, Key, Value};
use serde::{Deserialize, Serialize};
use tracing::trace;
use ulid::Ulid;

use aruna_core::metadata::protocol::{MetadataTransportMessage, encode_message, metadata_request};
use aruna_core::placement::selector::select_top_peers;
use aruna_ops_identity::forward::fetch::read_answer;

pub const AUDIT_PAGE_LIMIT: usize = MAX_AUDIT_RECORDS;
pub const AUDIT_PAGE_SIZE: usize = 50;
const AUDIT_CURSOR_VERSION: u8 = 1;
const AUDIT_CURSOR_BYTES: usize = 256;
const AUDIT_CURSOR_CHARS: usize = 384;
pub const AUDIT_DEADLINE_SECS: u64 = 30;
const AUDIT_FANOUT_CONCURRENCY: usize = 8;
const AUDIT_PEER_DEADLINE: Duration = Duration::from_secs(3);
/// The longest the peers of a fan-out are waited for when the caller gives no wait.
const AUDIT_FANOUT_DEADLINE: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, PartialEq)]
pub struct ListAuditRequest {
    pub group_id: GroupId,
    pub document_id: Option<Ulid>,
    pub cursor: Option<String>,
    pub limit: Option<usize>,
    pub local_authorized: bool,
}

/// A partial result has no cursor because records may be missing or conflicting.
#[derive(Debug, Clone, PartialEq)]
pub struct AuditAggregate {
    pub records: Vec<MetadataAuditRecord>,
    pub next_cursor: Option<String>,
    pub partial: bool,
    pub missing_nodes: Vec<NodeId>,
    pub missing_overflow: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ListAuditError {
    #[error("audit read unavailable")]
    Unavailable,
    #[error("audit authorization requires a bearer token")]
    Unauthorized,
    #[error("invalid audit cursor")]
    InvalidCursor,
    #[error("audit read failed: {0}")]
    Storage(String),
}

impl From<IoError> for ListAuditError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.to_string())
    }
}

#[derive(Serialize, Deserialize)]
struct AuditCursor {
    version: u8,
    realm_id: RealmId,
    config_digest: [u8; 32],
    group_id: GroupId,
    document_id: Option<Ulid>,
    key: Vec<u8>,
}

fn encode_cursor(
    realm_id: RealmId,
    config_digest: [u8; 32],
    group_id: GroupId,
    document_id: Option<Ulid>,
    key: Vec<u8>,
) -> String {
    cursor::encode_value(&AuditCursor {
        version: AUDIT_CURSOR_VERSION,
        realm_id,
        config_digest,
        group_id,
        document_id,
        key,
    })
    .unwrap_or_default()
}

pub(super) fn decode_cursor(
    cursor: &str,
    realm_id: RealmId,
    config_digest: [u8; 32],
    group_id: GroupId,
    document_id: Option<Ulid>,
) -> Result<Vec<u8>, ListAuditError> {
    if cursor.len() > AUDIT_CURSOR_CHARS {
        return Err(ListAuditError::InvalidCursor);
    }
    let bytes = cursor::decode(cursor).map_err(|_| ListAuditError::InvalidCursor)?;
    if bytes.len() > AUDIT_CURSOR_BYTES {
        return Err(ListAuditError::InvalidCursor);
    }
    let (cursor, rest) = postcard::take_from_bytes::<AuditCursor>(&bytes)
        .map_err(|_| ListAuditError::InvalidCursor)?;
    if cursor.version != AUDIT_CURSOR_VERSION
        || !rest.is_empty()
        || cursor.realm_id != realm_id
        || cursor.config_digest != config_digest
        || cursor.group_id != group_id
        || cursor.document_id != document_id
        || cursor.key.len() != AUDIT_KEY_BYTES
    {
        return Err(ListAuditError::InvalidCursor);
    }
    if !cursor.key.starts_with(&audit_prefix(group_id, document_id)) {
        return Err(ListAuditError::InvalidCursor);
    }
    Ok(cursor.key)
}

/// The audit rows of a group, or of one document in it.
fn audit_prefix(group_id: GroupId, document_id: Option<Ulid>) -> Vec<u8> {
    let mut prefix = group_id.to_bytes().to_vec();
    if let Some(document_id) = document_id {
        prefix.extend_from_slice(&document_id.to_bytes());
    }
    prefix
}

fn audit_iter_effect(
    group_id: GroupId,
    document_id: Option<Ulid>,
    start_after: &Option<Vec<u8>>,
    limit: usize,
) -> Effect {
    Effect::Storage(StorageEffect::Iter {
        key_space: METADATA_AUDIT_KEYSPACE,
        prefix: Some(audit_prefix(group_id, document_id).into()),
        start: start_after.clone().map(|key| IterStart::After(key.into())),
        limit,
        txn_id: None,
    })
}

fn parse_audit_page(
    values: Vec<(Key, Value)>,
    next_start_after: Option<Key>,
    request: &AuditPageRequest,
) -> Result<AuditPageResponse, ListAuditError> {
    let mut records = Vec::with_capacity(values.len());
    for (key, value) in values {
        let record = postcard::from_bytes::<MetadataAuditRecord>(&value)
            .map_err(|error| ListAuditError::Storage(error.to_string()))?;
        records.push(AuditPageEntry {
            key: key.to_vec(),
            record,
        });
    }
    let page = AuditPageResponse {
        records,
        next_start_after: next_start_after.map(|key| key.to_vec()),
    };
    validate_page(request, &page).map_err(|error| ListAuditError::Storage(error.to_string()))?;
    Ok(page)
}

/// One node's local audit page as a sans-I/O operation: it reads one page of the audit
/// keyspace and returns it raw. The serving node runs it to answer a peer.
#[derive(Debug, PartialEq)]
pub struct LocalPageOperation {
    realm_id: RealmId,
    group_id: GroupId,
    document_id: Option<Ulid>,
    start_after: Option<Vec<u8>>,
    limit: usize,
}

impl LocalPageOperation {
    pub fn new(
        realm_id: RealmId,
        group_id: GroupId,
        document_id: Option<Ulid>,
        start_after: Option<Vec<u8>>,
        limit: usize,
    ) -> Self {
        let limit = limit.clamp(1, AUDIT_PAGE_LIMIT);
        Self {
            realm_id,
            group_id,
            document_id,
            start_after,
            limit,
        }
    }

    fn request(&self) -> AuditPageRequest {
        AuditPageRequest {
            auth_token: None,
            config_digest: [0u8; 32],
            realm_id: self.realm_id,
            group_id: self.group_id,
            document_id: self.document_id,
            start_after: self.start_after.clone(),
            limit: self.limit,
        }
    }
}

impl Operation for LocalPageOperation {
    type Output = AuditPageResponse;
    type Error = ListAuditError;

    fn first(&mut self) -> Result<Next<AuditPageResponse>, ListAuditError> {
        Ok(Next::Call(IoCall::Page {
            space: METADATA_AUDIT_KEYSPACE,
            prefix: audit_prefix(self.group_id, self.document_id).into(),
            after: self.start_after.clone().map(Key::from),
            limit: self.limit,
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<AuditPageResponse>, ListAuditError> {
        let (values, next) = result.page()?;
        Ok(Next::Done(parse_audit_page(values, next, &self.request())?))
    }
}

fn remember_peer(peers: &mut BTreeSet<NodeId>, node: NodeId) {
    if peers.len() < MAX_AUDIT_PEERS {
        peers.insert(node);
    }
}

#[derive(Default)]
struct PeerSelection {
    selected: Vec<NodeId>,
    omitted: BTreeSet<NodeId>,
    missing_count: usize,
}

fn audit_scope(
    realm_id: RealmId,
    local_node: NodeId,
    group_id: GroupId,
    document_id: Option<Ulid>,
    start_after: Option<&[u8]>,
    limit: usize,
    config_digest: [u8; 32],
) -> Vec<u8> {
    let mut scope = Vec::with_capacity(32 + 32 + 16 + 1 + 16 + 1 + 48 + 8 + 32);
    scope.extend_from_slice(realm_id.as_bytes());
    scope.extend_from_slice(local_node.as_bytes());
    scope.extend_from_slice(&group_id.to_bytes());
    match document_id {
        Some(document_id) => {
            scope.push(1);
            scope.extend_from_slice(&document_id.to_bytes());
        }
        None => scope.push(0),
    }
    match start_after {
        Some(start_after) => {
            scope.push(1);
            scope.extend_from_slice(start_after);
        }
        None => scope.push(0),
    }
    scope.extend_from_slice(&limit.to_be_bytes());
    scope.extend_from_slice(&config_digest);
    scope
}

fn select_peers<I>(peers: I, limit: usize, scope: &[u8]) -> PeerSelection
where
    I: IntoIterator<Item = NodeId>,
{
    let mut omitted = BTreeSet::new();
    let mut missing_count = 0usize;
    let selected = select_top_peers(peers, scope, limit.min(MAX_AUDIT_PEERS), |node| {
        remember_peer(&mut omitted, node);
        missing_count = missing_count.saturating_add(1);
    });
    PeerSelection {
        selected,
        omitted,
        missing_count,
    }
}

/// Gathers a group's audit trail across realm nodes as a sans-I/O operation: it scans the
/// local keyspace and asks every selected peer in one group, then merges the pages. A member
/// still running at the group's deadline marks its nodes missing. Node selection is the caller's.
#[derive(Debug, PartialEq)]
pub struct ListAuditOperation {
    realm_id: RealmId,
    local_node: NodeId,
    include_local: bool,
    group_id: GroupId,
    document_id: Option<Ulid>,
    peers: Vec<NodeId>,
    start_after: Option<Vec<u8>>,
    limit: usize,
    auth_token: Option<AuthToken>,
    config_digest: [u8; 32],
    wait: Option<Duration>,
    local_failed: bool,
    batch: AuditPageBatch,
}

type AuditTurn = Result<Next<AuditAggregate>, ListAuditError>;

impl ListAuditOperation {
    pub fn new<I>(
        request: AuditPageRequest,
        local_node: NodeId,
        include_local: bool,
        peers: I,
    ) -> Self
    where
        I: IntoIterator<Item = NodeId>,
    {
        let AuditPageRequest {
            auth_token,
            config_digest,
            realm_id,
            group_id,
            document_id,
            start_after,
            limit,
        } = request;
        let limit = limit.clamp(1, AUDIT_PAGE_LIMIT);
        let scope = audit_scope(
            realm_id,
            local_node,
            group_id,
            document_id,
            start_after.as_deref(),
            limit,
            config_digest,
        );
        let PeerSelection {
            selected,
            omitted,
            missing_count,
        } = select_peers(peers, MAX_AUDIT_PEERS, &scope);
        let mut batch = AuditPageBatch::with_limit(limit);
        for node in omitted {
            batch.mark_missing(node);
        }
        batch.missing_overflow = batch
            .missing_overflow
            .saturating_add(missing_count.saturating_sub(batch.missing_nodes.len()));
        Self {
            realm_id,
            local_node,
            include_local,
            group_id,
            document_id,
            peers: selected,
            start_after,
            limit,
            auth_token,
            config_digest,
            wait: None,
            local_failed: false,
            batch,
        }
    }

    /// Answers within `wait`: the local page or the peer pages not read by then are missing.
    pub fn within(mut self, wait: Duration) -> Self {
        self.wait = Some(wait);
        self
    }

    fn request(&self) -> AuditPageRequest {
        AuditPageRequest {
            auth_token: self.auth_token.clone(),
            config_digest: self.config_digest,
            realm_id: self.realm_id,
            group_id: self.group_id,
            document_id: self.document_id,
            start_after: self.start_after.clone(),
            limit: self.limit,
        }
    }

    // One request per peer; a request that cannot be encoded leaves every peer missing.
    fn peer_members(&mut self) -> Vec<Effect> {
        let request = self.request();
        let Ok(frame) = encode_message(&MetadataTransportMessage::ForwardAuditPage { request })
        else {
            for node in std::mem::take(&mut self.peers) {
                self.batch.mark_missing(node);
            }
            return Vec::new();
        };
        (self.peers.iter())
            .map(|peer| {
                let request = metadata_request(*peer, frame.clone(), AUDIT_PEER_DEADLINE);
                Effect::Net(NetEffect::MetadataRequest(Box::new(request)))
            })
            .collect()
    }

    fn local_result(&mut self, result: GroupResult) -> Result<(), ListAuditError> {
        let event = match result {
            GroupResult::Done(event) => *event,
            GroupResult::Unfinished | GroupResult::Refused => {
                self.local_failed = true;
                self.batch.mark_missing(self.local_node);
                return Ok(());
            }
        };
        let (values, next_start_after) = match event {
            Event::Storage(StorageEvent::IterResult {
                values,
                next_start_after,
            }) => (values, next_start_after),
            Event::Storage(StorageEvent::Error { error }) => {
                return Err(ListAuditError::Storage(error.to_string()));
            }
            other => return Err(unexpected_event(other.label())),
        };
        let page = parse_audit_page(values, next_start_after, &self.request())?;
        if page.records.is_empty() {
            return Ok(());
        }
        let mut local_batch = AuditPageBatch::with_limit(self.limit);
        local_batch
            .add_page(self.local_node, page, &self.request())
            .map_err(|error| ListAuditError::Storage(error.to_string()))?;
        local_batch.completed_nodes.clear();
        self.batch.merge(local_batch);
        Ok(())
    }

    fn peers_result(&mut self, mut results: impl Iterator<Item = GroupResult>) {
        let request = self.request();
        let mut batch = AuditPageBatch::with_limit(self.limit);
        for node in &self.peers {
            match read_answer(*node, results.next()) {
                Ok(MetadataTransportMessage::ForwardedAuditPage { result: Ok(page) }) => {
                    // A rejected page marks its node missing.
                    if let Err(error) = batch.add_page(*node, page, &request) {
                        trace!(?node, ?error, "Rejected audit page");
                    }
                }
                _ => {
                    trace!(?node, "Audit page unavailable");
                    batch.mark_missing(*node);
                }
            }
        }
        self.batch.merge(batch);
    }

    fn aggregate(&mut self) -> AuditAggregate {
        let batch = std::mem::take(&mut self.batch);
        let records: Vec<MetadataAuditRecord> = batch
            .records
            .values()
            .take(self.limit)
            .map(|candidate| candidate.entry.record.clone())
            .collect();
        let cutoff = if batch.records.len() > self.limit {
            batch
                .records
                .keys()
                .nth(self.limit.saturating_sub(1))
                .cloned()
        } else {
            batch.horizon.clone()
        };
        let missing: Vec<NodeId> = batch.missing_nodes.iter().copied().collect();
        let partial = !missing.is_empty()
            || batch.missing_overflow > 0
            || batch.conflict
            || self.local_failed;
        let next_cursor = match partial {
            true => None,
            false => cutoff.map(|key| {
                encode_cursor(
                    self.realm_id,
                    self.config_digest,
                    self.group_id,
                    self.document_id,
                    key,
                )
            }),
        };
        AuditAggregate {
            records,
            next_cursor,
            partial,
            missing_nodes: missing,
            missing_overflow: batch.missing_overflow,
        }
    }
}

fn failure(message: &str) -> ListAuditError {
    ListAuditError::Storage(message.to_string())
}

fn unexpected_event(label: &str) -> ListAuditError {
    ListAuditError::Storage(format!("unexpected audit event {label}"))
}

impl Operation for ListAuditOperation {
    type Output = AuditAggregate;
    type Error = ListAuditError;

    fn first(&mut self) -> AuditTurn {
        let mut members = Vec::new();
        if self.include_local {
            let local = audit_iter_effect(
                self.group_id,
                self.document_id,
                &self.start_after,
                self.limit,
            );
            members.push(local);
        }
        members.extend(self.peer_members());
        if members.is_empty() {
            return Ok(Next::Done(self.aggregate()));
        }
        let limit = usize::from(self.include_local) + AUDIT_FANOUT_CONCURRENCY;
        let fallback = (!self.peers.is_empty()).then_some(AUDIT_FANOUT_DEADLINE);
        let form = GroupForm::All {
            deadline: self.wait.or(fallback),
        };
        Ok(Next::Call(IoCall::Group(EffectGroup {
            members,
            limit,
            form,
        })))
    }

    fn next(&mut self, result: IoResult) -> AuditTurn {
        let IoResult::Group(GroupEvent::Finished { results }) = result else {
            return Err(unexpected_event(result.label()));
        };
        let mut results = results.into_iter();
        if self.include_local {
            let local = results.next();
            self.local_result(local.ok_or_else(|| failure("audit group result missing"))?)?;
        }
        self.peers_result(results);
        Ok(Next::Done(self.aggregate()))
    }
}

#[cfg(test)]
#[path = "trail_page_tests.rs"]
mod tests;
