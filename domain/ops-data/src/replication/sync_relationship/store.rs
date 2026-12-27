//! Writes one sync relationship record in the keyspace of its direction.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoResult, Next};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::read_row;
use aruna_core::structs::sync_relationship::{SyncRelationship, SyncState};

use super::{SyncRelationshipDirection, SyncRelationshipError, storage_key, write_call};

/// Writes `relationship` and answers it back.
#[derive(Debug, PartialEq)]
pub struct StoreRelationshipOperation {
    relationship: SyncRelationship,
    direction: SyncRelationshipDirection,
    /// The state an update started from, until the stored record was read.
    previous: Option<SyncState>,
}

impl StoreRelationshipOperation {
    pub fn new(relationship: SyncRelationship, direction: SyncRelationshipDirection) -> Self {
        Self {
            relationship,
            direction,
            previous: None,
        }
    }

    /// Stores a change of an outgoing record read in state `previous`. The status, and a state
    /// the change leaves alone, stay as a copy that still ran stored them since.
    pub fn update(relationship: SyncRelationship, previous: SyncState) -> Self {
        Self {
            previous: Some(previous),
            ..Self::new(relationship, SyncRelationshipDirection::Outgoing)
        }
    }

    fn merge(&mut self, stored: SyncRelationship, previous: SyncState) {
        let resumed = self.relationship.state == SyncState::Enabled
            && matches!(stored.state, SyncState::Failed { .. });
        self.relationship.status = stored.status;
        if self.relationship.state == previous {
            self.relationship.state = stored.state;
        } else if resumed {
            self.relationship.status.last_error = None;
            self.relationship.status.counters.consecutive_failures = 0;
        }
    }
}

impl Operation for StoreRelationshipOperation {
    type Output = SyncRelationship;
    type Error = SyncRelationshipError;

    fn first(&mut self) -> Result<Next<SyncRelationship>, SyncRelationshipError> {
        if self.previous.is_some() {
            let key = storage_key(self.direction, &self.relationship)?;
            return Ok(Next::Call(read_row(self.direction.keyspace(), key)));
        }
        Ok(Next::Call(write_call(self.direction, &self.relationship)?))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<SyncRelationship>, SyncRelationshipError> {
        if let Some(previous) = self.previous.take() {
            let stored = result.value()?.ok_or(SyncRelationshipError::NotFound)?;
            self.merge(SyncRelationship::from_bytes(&stored)?, previous);
            return Ok(Next::Call(write_call(self.direction, &self.relationship)?));
        }
        result.done()?;
        Ok(Next::Done(self.relationship.clone()))
    }

    fn transaction(&self) -> TransactionMode {
        match self.previous {
            Some(_) => TransactionMode::Write,
            None => TransactionMode::None,
        }
    }
}
