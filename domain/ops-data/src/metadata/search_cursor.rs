//! Signs, parses and merges the cursors that page metadata search results.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use aruna_core::cursor;
use aruna_core::cursor::SEARCH_CURSOR_CONTEXT;
use aruna_core::id::NodeId;
use aruna_core::metadata::MetadataSearchHit;
use aruna_core::types::GroupId;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::api::read_types::ApiQueryMode;

pub use aruna_core::metadata::rank::SearchWatermark;
use aruna_core::metadata::rank::rank_order;

pub const SEARCH_PAGE_SIZE: usize = 25;
pub const SEARCH_MAX_PAGE: usize = 100;
pub const SEARCH_DEPTH: usize = craqle::MAX_SEARCH_LIMIT;
pub const MAX_PAGINATION_DEPTH: usize = 1000;

const SEARCH_CURSOR_VERSION: u8 = 2;
// Cursors are signed, but keep a resume cap to bound fan-out if a trusted signer
// issues an unexpectedly large continuation.
const MAX_RESUME_NODES: usize = 64;

/// Signed, query-bound continuation envelope. Serialized with postcard and
/// base64url so it stays compact and URL-safe; `payload` holds query fields.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SignedCursor<P> {
    pub version: u8,
    pub signer: [u8; 32],
    pub fingerprint: [u8; 32],
    pub payload: P,
    pub signature: iroh::Signature,
}

impl<P: Serialize> SignedCursor<P> {
    pub fn encode(&self) -> Result<String, postcard::Error> {
        Ok(cursor::encode(postcard::to_allocvec(self)?))
    }

    pub fn build_signed(
        version: u8,
        context: &[u8],
        fingerprint: [u8; 32],
        payload: P,
        signer: NodeId,
        sign: impl FnOnce(&[u8]) -> iroh::Signature,
    ) -> Result<Self, postcard::Error> {
        let signer = *signer.as_bytes();
        let signing_bytes = cursor_signing_bytes(context, version, signer, fingerprint, &payload)?;
        let signature = sign(&signing_bytes);
        Ok(Self {
            version,
            signer,
            fingerprint,
            payload,
            signature,
        })
    }

    /// The bytes the signer signs, under the signature context of this cursor kind.
    pub fn signing_bytes(&self, context: &[u8]) -> Result<Vec<u8>, postcard::Error> {
        cursor_signing_bytes(
            context,
            self.version,
            self.signer,
            self.fingerprint,
            &self.payload,
        )
    }
}

impl<P: Serialize + DeserializeOwned> SignedCursor<P> {
    pub fn decode_verified<F>(
        raw: &str,
        context: &[u8],
        authorized_signers: &[NodeId],
        check: F,
    ) -> Result<Self, CursorEnvelopeError>
    where
        F: FnOnce(&Self) -> Result<(), CursorEnvelopeError>,
    {
        let cursor: Self = cursor::decode_value(raw).map_err(|_| CursorEnvelopeError::Invalid)?;
        check(&cursor)?;
        let signer =
            NodeId::from_bytes(&cursor.signer).map_err(|_| CursorEnvelopeError::Invalid)?;
        if !authorized_signers.contains(&signer) {
            return Err(CursorEnvelopeError::Invalid);
        }
        let signing_bytes = cursor
            .signing_bytes(context)
            .map_err(|_| CursorEnvelopeError::Invalid)?;
        signer
            .verify(&signing_bytes, &cursor.signature)
            .map_err(|_| CursorEnvelopeError::Invalid)?;
        Ok(cursor)
    }
}

impl SignedCursor<SearchCursorPayload> {
    pub fn new_signed(
        fingerprint: [u8; 32],
        watermark: SearchWatermark,
        resume: Vec<(NodeId, u32)>,
        signer: NodeId,
        sign: impl FnOnce(&[u8]) -> iroh::Signature,
    ) -> Result<Self, postcard::Error> {
        let mut resume: Vec<_> = resume
            .into_iter()
            .map(|(node_id, position)| (*node_id.as_bytes(), position))
            .collect();
        // Never emit more resume entries than decode accepts, or the served
        // cursor 400s on replay; keep the deepest-progress nodes on overflow.
        if resume.len() > MAX_RESUME_NODES {
            resume.sort_unstable_by_key(|entry| std::cmp::Reverse(entry.1));
            resume.truncate(MAX_RESUME_NODES);
        }
        Self::build_signed(
            SEARCH_CURSOR_VERSION,
            SEARCH_CURSOR_CONTEXT,
            fingerprint,
            SearchCursorPayload { watermark, resume },
            signer,
            sign,
        )
    }

    pub fn decode(raw: &str, authorized_signers: &[NodeId]) -> Result<Self, SearchCursorError> {
        Self::decode_verified(raw, SEARCH_CURSOR_CONTEXT, authorized_signers, |cursor| {
            if cursor.version != SEARCH_CURSOR_VERSION
                || cursor.payload.resume.len() > MAX_RESUME_NODES
            {
                Err(CursorEnvelopeError::Invalid)
            } else {
                Ok(())
            }
        })
        .map_err(SearchCursorError::from)
    }

    pub fn resume_positions(&self) -> HashMap<NodeId, u32> {
        let mut positions = HashMap::new();
        for (bytes, position) in &self.payload.resume {
            if let Ok(node_id) = NodeId::from_bytes(bytes) {
                let entry = positions.entry(node_id).or_insert(0u32);
                *entry = entry.saturating_add(*position);
            }
        }
        positions
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum CursorEnvelopeError {
    #[error("invalid cursor")]
    Invalid,
    #[error("cursor does not match query")]
    QueryMismatch,
}

/// The signature a cursor carries until the node signs its signing bytes.
pub fn blank_signature(_: &[u8]) -> iroh::Signature {
    iroh::Signature::from_bytes(&[0; 64])
}

fn cursor_signing_bytes<P: Serialize>(
    context: &[u8],
    version: u8,
    signer: [u8; 32],
    fingerprint: [u8; 32],
    payload: &P,
) -> Result<Vec<u8>, postcard::Error> {
    #[derive(Serialize)]
    struct SigningPayload<'a, P> {
        version: u8,
        signer: [u8; 32],
        fingerprint: [u8; 32],
        payload: &'a P,
    }
    let payload = postcard::to_allocvec(&SigningPayload {
        version,
        signer,
        fingerprint,
        payload,
    })?;
    let mut bytes = Vec::with_capacity(context.len() + 1 + payload.len());
    bytes.extend_from_slice(context);
    bytes.push(0);
    bytes.extend_from_slice(&payload);
    Ok(bytes)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchCursorPayload {
    pub watermark: SearchWatermark,
    pub resume: Vec<([u8; 32], u32)>,
}

pub type SearchCursor = SignedCursor<SearchCursorPayload>;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SearchCursorError {
    #[error("invalid search cursor")]
    Invalid,
    #[error("search cursor does not match query")]
    QueryMismatch,
}

impl From<CursorEnvelopeError> for SearchCursorError {
    fn from(error: CursorEnvelopeError) -> Self {
        match error {
            CursorEnvelopeError::Invalid => Self::Invalid,
            CursorEnvelopeError::QueryMismatch => Self::QueryMismatch,
        }
    }
}

/// Binds a cursor to the query that produced it. Recomputed on every continuation
/// request; a mismatch rejects the cursor. The query string itself is not stored.
pub fn query_fingerprint(
    query: &str,
    graph_iris: Option<&[String]>,
    mode: Option<ApiQueryMode>,
    conforms_to: Option<&str>,
    group_id: Option<GroupId>,
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(query.as_bytes());
    hasher.update(&[0x00]);
    let mut graphs: Vec<&String> = graph_iris
        .map(|iris| iris.iter().collect())
        .unwrap_or_default();
    graphs.sort();
    graphs.dedup();
    for graph in graphs {
        hasher.update(graph.as_bytes());
        hasher.update(&[0x00]);
    }
    hasher.update(&[mode_byte(mode)]);
    match conforms_to {
        Some(iri) => {
            hasher.update(&[0x01]);
            hasher.update(iri.as_bytes());
            hasher.update(&[0x00]);
        }
        None => {
            hasher.update(&[0x00]);
        }
    }
    match group_id {
        Some(group_id) => {
            hasher.update(&[0x01]);
            hasher.update(&group_id.to_bytes());
        }
        None => {
            hasher.update(&[0x00]);
        }
    }
    *hasher.finalize().as_bytes()
}

fn mode_byte(mode: Option<ApiQueryMode>) -> u8 {
    match mode {
        None => 0,
        Some(ApiQueryMode::Local) => 1,
        Some(ApiQueryMode::Distributed) => 2,
    }
}

/// Raw hits returned by one answering node, plus whether the node returned exactly
/// its requested limit (so it may still hold deeper results).
pub struct NodeSearchResult {
    pub node_id: NodeId,
    pub hits: Vec<MetadataSearchHit>,
    pub saturated: bool,
}

pub struct SearchPageCursor {
    pub watermark: SearchWatermark,
    pub resume: Vec<(NodeId, u32)>,
}

pub struct SearchPage {
    pub hits: Vec<MetadataSearchHit>,
    pub next: Option<SearchPageCursor>,
    pub truncated: bool,
}

/// Deduplicate hits on `(graph_iri, subject_iri)`, keeping the highest score
/// (smallest `document_id` on ties) and any title, snippet or subject types;
/// final order is craqle's: score descending, then a hash of graph and subject.
pub fn merge_search_hits(hits: Vec<MetadataSearchHit>) -> Vec<MetadataSearchHit> {
    let mut deduped: HashMap<(String, String), MetadataSearchHit> = HashMap::new();
    for hit in hits {
        let key = (hit.graph_iri.clone(), hit.subject_iri.clone());
        match deduped.get_mut(&key) {
            Some(existing) => {
                let replace = match hit.score.total_cmp(&existing.score) {
                    Ordering::Greater => true,
                    Ordering::Less => false,
                    Ordering::Equal => hit.document_id < existing.document_id,
                };
                if replace {
                    let mut winner = hit;
                    if winner.snippet.is_none() {
                        winner.snippet = existing.snippet.take();
                    }
                    if winner.subject_types.is_empty() {
                        winner.subject_types = std::mem::take(&mut existing.subject_types);
                    }
                    *existing = winner;
                } else {
                    if existing.snippet.is_none() {
                        existing.snippet = hit.snippet;
                    }
                    if existing.subject_types.is_empty() {
                        existing.subject_types = hit.subject_types;
                    }
                }
            }
            None => {
                deduped.insert(key, hit);
            }
        }
    }
    let mut hits: Vec<MetadataSearchHit> = deduped.into_values().collect();
    hits.sort_by(compare_hits);
    hits
}

pub(super) fn compare_hits(left: &MetadataSearchHit, right: &MetadataSearchHit) -> Ordering {
    rank_order(
        (left.score, &left.graph_iri, &left.subject_iri),
        (right.score, &right.graph_iri, &right.subject_iri),
    )
}

/// Orders equal-score `(graph, subject)` candidates as watermarks do; a node
/// that cuts candidates before paging must cut them in this order.
pub(super) fn tie_order(left: (&str, &str), right: (&str, &str)) -> Ordering {
    rank_order((0.0, left.0, left.1), (0.0, right.0, right.1))
}

/// Turn merged node results into one page plus an optional continuation.
/// `watermark` drops hits already emitted in merged order; a page continues
/// while any node is saturated, and paging stops at `max_depth`.
pub fn paginate(
    node_results: Vec<NodeSearchResult>,
    watermark: Option<SearchWatermark>,
    page_size: usize,
    max_depth: usize,
) -> SearchPage {
    // Behind the last hit of a part that was cut may be others, so no page goes past the first one.
    let known = (node_results.iter().filter(|part| part.saturated))
        .filter_map(|part| {
            part.hits
                .iter()
                .max_by(|left, right| compare_hits(left, right))
        })
        .min_by(|left, right| compare_hits(left, right))
        .cloned();
    // One node may answer more than one shard round; combine its hits so its resume is unique.
    let node_results =
        node_results
            .into_iter()
            .fold(Vec::<NodeSearchResult>::new(), |mut combined, part| {
                match combined
                    .iter_mut()
                    .find(|node| node.node_id == part.node_id)
                {
                    Some(node) => {
                        node.hits.extend(part.hits);
                        node.saturated |= part.saturated;
                    }
                    None => combined.push(part),
                }
                combined
            });

    let merged = merge_search_hits(
        node_results
            .iter()
            .flat_map(|node| node.hits.iter().cloned())
            .collect(),
    );

    let mut remaining: Vec<MetadataSearchHit> = match &watermark {
        Some(mark) => merged
            .into_iter()
            .filter(|hit| hit_after_watermark(hit, mark))
            .collect(),
        None => merged,
    };

    let is_known = |hit: &&MetadataSearchHit| {
        (known.as_ref()).is_none_or(|known| compare_hits(hit, known) != Ordering::Greater)
    };
    let page_len = (remaining.iter().take(page_size))
        .take_while(is_known)
        .count();
    let page: Vec<MetadataSearchHit> = remaining.drain(..page_len).collect();
    let leftover = !remaining.is_empty();
    let saturated = node_results.iter().any(|node| node.saturated);

    let next_watermark = page.last().map(watermark_of).or(watermark);
    let has_more = leftover || saturated;

    let mut truncated = false;
    let next = if has_more {
        match next_watermark {
            Some(mark) => {
                let pending: HashSet<(&str, &str)> = remaining
                    .iter()
                    .map(|hit| (hit.graph_iri.as_str(), hit.subject_iri.as_str()))
                    .collect();
                let resume: Vec<(NodeId, u32)> = node_results
                    .iter()
                    .map(|node| {
                        // Count hits at or above the watermark plus saturated below-watermark
                        // duplicates that will not re-emit, so a duplicate-only prefix advances.
                        let position = node
                            .hits
                            .iter()
                            .filter(|hit| {
                                !hit_after_watermark(hit, &mark)
                                    || (node.saturated
                                        && !pending.contains(&(
                                            hit.graph_iri.as_str(),
                                            hit.subject_iri.as_str(),
                                        )))
                            })
                            .count() as u32;
                        (node.node_id, position)
                    })
                    .collect();
                let deepest = resume
                    .iter()
                    .map(|(_, position)| *position as usize)
                    .max()
                    .unwrap_or(0);
                if deepest >= max_depth {
                    truncated = true;
                    None
                } else {
                    Some(SearchPageCursor {
                        watermark: mark,
                        resume,
                    })
                }
            }
            None => None,
        }
    } else {
        None
    };

    SearchPage {
        hits: page,
        next,
        truncated,
    }
}

/// How many hits each node is asked for: one page behind the deepest position of any node, since a
/// shard may be answered by another node than on the last page.
pub fn resume_fetch_limit(
    resume: &HashMap<NodeId, u32>,
    page_size: usize,
    max_depth: usize,
) -> usize {
    let deepest = resume.values().copied().max().unwrap_or(0) as usize;
    deepest.saturating_add(page_size).min(max_depth)
}

fn hit_after_watermark(hit: &MetadataSearchHit, watermark: &SearchWatermark) -> bool {
    rank_order(
        (hit.score, &hit.graph_iri, &hit.subject_iri),
        (
            watermark.score,
            &watermark.graph_iri,
            &watermark.subject_iri,
        ),
    ) == Ordering::Greater
}

fn watermark_of(hit: &MetadataSearchHit) -> SearchWatermark {
    SearchWatermark {
        score: hit.score,
        graph_iri: hit.graph_iri.clone(),
        subject_iri: hit.subject_iri.clone(),
    }
}

#[cfg(test)]
#[path = "search_cursor_tests.rs"]
mod pure_tests;
