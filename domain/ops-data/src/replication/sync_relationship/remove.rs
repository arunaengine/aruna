//! Removes an outgoing relationship for a delete flow, keeping a stub when it serves references.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::keyspaces::RELATIONSHIP_OUT_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::row_plan::{PlanOperation, PlanRows, PlanStop, Planned, RowPlan};
use aruna_core::structs::sync_relationship::{SyncRelationship, SyncState};
use aruna_core::types::{Key, Value};

use super::{
    ClearFingerprintsOperation, SyncRelationshipDirection, SyncRelationshipError, storage_key,
};

/// Relationships serving references are detached, not deleted: reads are authorized through
/// the outgoing record, so a stub must survive for retained data to stay readable.
#[derive(Debug, PartialEq)]
pub struct RemoveOutgoingOperation {
    relationship: SyncRelationship,
    /// Whether the fingerprints are gone, so that the record goes next.
    cleared: bool,
}

impl RemoveOutgoingOperation {
    pub fn new(relationship: SyncRelationship) -> Self {
        Self {
            relationship,
            cleared: false,
        }
    }
}

impl Operation for RemoveOutgoingOperation {
    type Output = ();
    type Error = SyncRelationshipError;

    fn first(&mut self) -> Result<Next<()>, SyncRelationshipError> {
        self.relationship.validate()?;
        let clear = ClearFingerprintsOperation::new(self.relationship.id);
        Ok(Next::Call(IoCall::child(clear)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, SyncRelationshipError> {
        result.child::<(), SyncRelationshipError>()??;
        if std::mem::replace(&mut self.cleared, true) {
            return Ok(Next::Done(()));
        }
        let key = storage_key(SyncRelationshipDirection::Outgoing, &self.relationship)?;
        let build = move || PlanOperation::new(RemoveRecordPlan(key.clone()));
        let seed = self.relationship.id.to_bytes();
        Ok(Next::Call(IoCall::retry_with(build, &seed)))
    }
}

/// Removes the outgoing record under this key as it is stored now, since its status or its
/// references may have changed after the caller read it.
#[derive(Debug, PartialEq)]
struct RemoveRecordPlan(Key);

impl RowPlan for RemoveRecordPlan {
    type Output = ();
    type Error = SyncRelationshipError;

    fn plan(&self, rows: &mut PlanRows) -> Result<Planned<()>, PlanStop<SyncRelationshipError>> {
        let stored = rows.read(RELATIONSHIP_OUT_KEYSPACE, self.0.clone())?;
        self.remove(stored).map_err(PlanStop::Failed)
    }

    fn conflict_retries() -> u32 {
        3
    }
}

impl RemoveRecordPlan {
    fn remove(&self, stored: Option<Value>) -> Result<Planned<()>, SyncRelationshipError> {
        let Some(stored) = stored else {
            return Ok(Planned::output(()));
        };
        let stored = SyncRelationship::from_bytes(&stored)?;
        let row = (RELATIONSHIP_OUT_KEYSPACE, self.0.clone());
        if !stored.serves_references() {
            return Ok(Planned::changes((), vec![row], Vec::new()));
        }
        let stub = SyncRelationship {
            state: SyncState::Detached,
            ..stored
        };
        let write = (row.0, row.1, Value::from(stub.to_bytes()?));
        Ok(Planned::changes((), Vec::new(), vec![write]))
    }
}

#[cfg(test)]
mod tests {
    use super::super::storage_key;
    use super::super::tests::relationship;
    use super::*;
    use aruna_core::calls::{ChildOutcome, IoError};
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

    /// What becomes of a record that is stored like this.
    fn planned(stored: Option<SyncRelationship>) -> Planned<()> {
        let stored = stored.map(|stored| ByteView::from(stored.to_bytes().unwrap()));
        RemoveRecordPlan(key()).remove(stored).unwrap()
    }

    // The fingerprints go first, then the record.
    #[test]
    fn removes_in_order() {
        let mut operation = RemoveOutgoingOperation::new(plain());
        let done = || IoResult::Child(ChildOutcome::new(Ok::<(), SyncRelationshipError>(())));
        assert!(matches!(
            operation.first(),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        assert!(matches!(
            operation.next(done()),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        assert_eq!(operation.next(done()), Ok(Next::Done(())));
    }

    #[test]
    fn deletes_plain_relationship() {
        let row = (RELATIONSHIP_OUT_KEYSPACE, key());
        let deleted = Planned::changes((), vec![row], Vec::new());
        assert_eq!(planned(Some(plain())), deleted);
        assert_eq!(planned(None), Planned::output(()));
    }

    #[test]
    fn detaches_serving_relationship() {
        let stub = SyncRelationship {
            state: SyncState::Detached,
            ..serving()
        };
        let row = (
            RELATIONSHIP_OUT_KEYSPACE,
            key(),
            ByteView::from(stub.to_bytes().unwrap()),
        );
        let detached = Planned::changes((), Vec::new(), vec![row]);
        assert_eq!(planned(Some(serving())), detached);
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
