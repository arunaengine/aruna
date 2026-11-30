//! Defines the score and identity order used by metadata search and its continuation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

/// Sort key of the last hit emitted on a page, used as the exact resume point in
/// the merged, deduplicated ordering.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchWatermark {
    pub score: f32,
    pub graph_iri: String,
    pub subject_iri: String,
}

impl PartialEq for SearchWatermark {
    fn eq(&self, other: &Self) -> bool {
        self.score.to_bits() == other.score.to_bits()
            && self.graph_iri == other.graph_iri
            && self.subject_iri == other.subject_iri
    }
}

impl Eq for SearchWatermark {}

// Must mirror craqle's hit order or watermarks can skip hits at fetch boundaries.
pub fn rank_order(left: (f32, &str, &str), right: (f32, &str, &str)) -> Ordering {
    right
        .0
        .total_cmp(&left.0)
        .then_with(|| stable_hit_key(left.1, left.2).cmp(&stable_hit_key(right.1, right.2)))
        .then_with(|| left.1.cmp(right.1))
        .then_with(|| left.2.cmp(right.2))
}

// Same tie-break key craqle hashes from the graph and subject of a hit.
fn stable_hit_key(graph_iri: &str, subject_iri: &str) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&(graph_iri.len() as u64).to_be_bytes());
    hasher.update(graph_iri.as_bytes());
    hasher.update(&(subject_iri.len() as u64).to_be_bytes());
    hasher.update(subject_iri.as_bytes());
    *hasher.finalize().as_bytes()
}

impl SearchWatermark {
    pub fn precedes(&self, score: f32, graph: &str, subject: &str) -> bool {
        rank_order(
            (self.score, &self.graph_iri, &self.subject_iri),
            (score, graph, subject),
        )
        .is_lt()
    }
}
