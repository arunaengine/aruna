//! Removes an outgoing relationship for a delete flow, keeping a stub when it serves references.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::operation::Operation;
use aruna_core::structs::sync_relationship::{SyncRelationship, SyncState};

use super::{
    ClearFingerprintsOperation, SyncRelationshipDirection, SyncRelationshipError, delete_call,
    record_step, write_call,
};

/// Relationships serving references are detached, not deleted: reads are authorized through
/// the outgoing record, so a stub must survive for retained data to stay readable.
#[derive(Debug, PartialEq)]
pub struct RemoveOutgoingOperation {
    relationship: SyncRelationship,
    /// The write or delete of the record, made once its fingerprints are gone.
    record: Option<IoCall>,
}

impl RemoveOutgoingOperation {
    pub fn new(relationship: SyncRelationship) -> Self {
        Self {
            relationship,
            record: None,
        }
    }
}

impl Operation for RemoveOutgoingOperation {
    type Output = ();
    type Error = SyncRelationshipError;

    fn first(&mut self) -> Result<Next<()>, SyncRelationshipError> {
        let outgoing = SyncRelationshipDirection::Outgoing;
        let call = if self.relationship.serves_references() {
            let stub = SyncRelationship {
                state: SyncState::Detached,
                ..self.relationship.clone()
            };
            write_call(outgoing, &stub)?
        } else {
            delete_call(outgoing, &self.relationship)?
        };
        self.record = Some(call);
        let clear = ClearFingerprintsOperation::new(self.relationship.id);
        Ok(Next::Call(IoCall::child(clear)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, SyncRelationshipError> {
        record_step(&mut self.record, result)
    }
}

#[cfg(test)]
mod tests {
    use super::super::storage_key;
    use super::super::tests::relationship;
    use super::*;
    use aruna_core::calls::{ChildOutcome, IoError};
    use aruna_core::keyspaces::RELATIONSHIP_OUT_KEYSPACE;
    use byteview::ByteView;

    fn plain() -> SyncRelationship {
        relationship(1, "source-a", "target-a")
    }

    fn serving() -> SyncRelationship {
        SyncRelationship {
            reference_serving: true,
            ..plain()
        }
    }

    fn key() -> aruna_core::types::Key {
        storage_key(SyncRelationshipDirection::Outgoing, &plain()).unwrap()
    }

    /// Answers the child that clears the fingerprints, which runs first.
    fn cleared(operation: &mut RemoveOutgoingOperation) -> Result<Next<()>, SyncRelationshipError> {
        assert!(matches!(
            operation.first(),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let outcome = ChildOutcome::new(Ok::<(), SyncRelationshipError>(()));
        operation.next(IoResult::Child(outcome))
    }

    #[test]
    fn deletes_plain_relationship() {
        let mut operation = RemoveOutgoingOperation::new(plain());
        let row = (RELATIONSHIP_OUT_KEYSPACE, key());
        assert_eq!(
            cleared(&mut operation),
            Ok(Next::Call(IoCall::Delete(vec![row])))
        );
        assert_eq!(operation.next(IoResult::Done), Ok(Next::Done(())));
    }

    #[test]
    fn detaches_serving_relationship() {
        let stub = SyncRelationship {
            state: SyncState::Detached,
            ..serving()
        };
        let mut operation = RemoveOutgoingOperation::new(serving());
        let row = (
            RELATIONSHIP_OUT_KEYSPACE,
            key(),
            ByteView::from(stub.to_bytes().unwrap()),
        );
        assert_eq!(
            cleared(&mut operation),
            Ok(Next::Call(IoCall::Write(vec![row])))
        );
        assert_eq!(operation.next(IoResult::Done), Ok(Next::Done(())));
    }

    #[test]
    fn refuses_bad_input() {
        let mut looping = plain();
        looping.target = looping.source.clone();
        assert!(matches!(
            RemoveOutgoingOperation::new(looping).first(),
            Err(SyncRelationshipError::Conversion(_))
        ));
        let mut operation = RemoveOutgoingOperation::new(plain());
        operation.first().unwrap();
        assert!(matches!(
            operation.next(IoResult::Values(vec![None])),
            Err(SyncRelationshipError::Io(IoError::Unexpected { .. }))
        ));
    }
}
