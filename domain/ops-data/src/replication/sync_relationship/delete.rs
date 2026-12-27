//! Deletes one sync relationship record from the keyspace of its direction.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::sync_relationship::SyncRelationship;

use super::{
    ClearFingerprintsOperation, SyncRelationshipDirection, SyncRelationshipError, delete_call,
    record_step,
};

/// Deletes the record of a valid `relationship`; an outgoing one loses its fingerprints first.
#[derive(Debug, PartialEq)]
pub struct DeleteRelationshipOperation {
    relationship: SyncRelationship,
    direction: SyncRelationshipDirection,
    /// The delete of an outgoing record, held while its fingerprints are cleared.
    record: Option<IoCall>,
}

impl DeleteRelationshipOperation {
    pub fn new(relationship: SyncRelationship, direction: SyncRelationshipDirection) -> Self {
        Self {
            relationship,
            direction,
            record: None,
        }
    }
}

impl Operation for DeleteRelationshipOperation {
    type Output = ();
    type Error = SyncRelationshipError;

    /// The record goes whatever it holds by now.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<()>, SyncRelationshipError> {
        let call = delete_call(self.direction, &self.relationship)?;
        if self.direction == SyncRelationshipDirection::Incoming {
            return Ok(Next::Call(call));
        }
        self.record = Some(call);
        let clear = ClearFingerprintsOperation::new(self.relationship.id);
        Ok(Next::Call(IoCall::child(clear)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, SyncRelationshipError> {
        record_step(&mut self.record, result)
    }
}
