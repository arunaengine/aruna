//! Reads where the history of former shard holders ends, as they reported it to the realm.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::calls::{IoError, IoResult, Next};
use aruna_core::document::shard_topic_id;
use aruna_core::effects::ShardLimits;
use aruna_core::keyspaces::DOCUMENT_STATE_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::reducer::decode_reducer_state;
use aruna_core::rows::read_row;
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::realm::RealmId;

/// Reads the limits from the stored realm state. It keeps every report, while the realm config
/// drops a transition once it is released. A failed read must install no publisher set.
#[derive(Debug, PartialEq)]
pub struct ShardLimitsOperation {
    realm_id: RealmId,
}

impl Operation for ShardLimitsOperation {
    type Output = Arc<ShardLimits>;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<Arc<ShardLimits>>, IoError> {
        let realm_id = self.realm_id;
        let key = reducer_state_key(&AdminDocumentTarget::RealmConfig { realm_id });
        Ok(Next::Call(read_row(DOCUMENT_STATE_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Arc<ShardLimits>>, IoError> {
        let Some(row) = result.value()? else {
            return Ok(Next::Done(Arc::default()));
        };
        let state =
            decode_reducer_state(&row).map_err(|error| IoError::Codec(error.to_string()))?;
        let limits = (state.drain_limits().into_iter())
            .map(|(placement, limits)| (shard_topic_id(self.realm_id, &placement), limits))
            .collect();
        Ok(Next::Done(Arc::new(limits)))
    }
}

impl ShardLimitsOperation {
    pub fn new(realm_id: RealmId) -> Self {
        Self { realm_id }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::calls::called;
    use aruna_core::reducer::AdminDocumentState;

    // A realm without a stored state has no reports. One that cannot be read is an error, or the
    // callers would refuse for good what a former holder may still have written.
    #[test]
    fn unreadable_state_fails() {
        let realm_id = RealmId::from_bytes([3; 32]);
        let read = |row: Option<Vec<u8>>| {
            let mut operation = ShardLimitsOperation::new(realm_id);
            called(operation.first());
            operation.next(IoResult::Values(vec![row.map(Into::into)]))
        };
        let state = AdminDocumentState::new(AdminDocumentTarget::RealmConfig { realm_id });
        let state = postcard::to_allocvec(&state).unwrap();
        for row in [None, Some(state)] {
            assert_eq!(read(row), Ok(Next::Done(Arc::default())));
        }
        assert!(matches!(read(Some(vec![0xff])), Err(IoError::Codec(_))));
    }
}
