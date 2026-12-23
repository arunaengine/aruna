//! Reads the answers of the graph store's caches, and builds its query indexes after a start.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::metadata::{MetadataEffect, MetadataError, MetadataEvent};
use aruna_core::operation::Operation;

/// The graph store's answer to a cache effect; an error answer is the effect's failure.
pub fn cache_answer(result: IoResult) -> Result<MetadataEvent, MetadataError> {
    match result.event()? {
        Event::Metadata(MetadataEvent::Error { error, .. }) => Err(error),
        Event::Metadata(answer) => Ok(answer),
        other => Err(MetadataError::Backend(format!(
            "unexpected metadata cache answer: {}",
            other.label()
        ))),
    }
}

/// Builds the graph store's query indexes, so the first query after boot finds them ready.
#[derive(Debug, PartialEq, Default)]
pub struct WarmCachesOperation;

impl WarmCachesOperation {
    pub fn new() -> Self {
        Self
    }
}

impl Operation for WarmCachesOperation {
    type Output = ();
    type Error = MetadataError;

    fn first(&mut self) -> Result<Next<()>, MetadataError> {
        let ensure = Effect::Metadata(MetadataEffect::EnsureIndexes);
        Ok(Next::Call(IoCall::from(ensure)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, MetadataError> {
        match cache_answer(result)? {
            MetadataEvent::IndexesReady => Ok(Next::Done(())),
            other => Err(MetadataError::Backend(format!(
                "unexpected metadata cache answer: {other:?}"
            ))),
        }
    }
}
