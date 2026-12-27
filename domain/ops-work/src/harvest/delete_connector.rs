//! Deletes a repository connector and its secret in one transaction.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::keyspaces::{
    CONNECTOR_INDEX_KEYSPACE, CONNECTOR_SECRET_KEYSPACE, HARVEST_SOURCE_KEYSPACE,
    LINK_CONNECTOR_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{self, PrefixPages};
use aruna_core::structs::execution::harvest::{HarvestSource, RepositoryConnector};
use aruna_core::types::{GroupId, Key};
use byteview::ByteView;
use ulid::Ulid;

use crate::harvest::repository::{HARVEST_PAGE_SIZE, source_prefix};
use crate::harvest::update_connector::UpdateConnectorError;
use aruna_ops_data::connectors::harvest_rows::{connector_key, connector_secret_key};

/// The call a delete waits for.
#[derive(Debug, PartialEq)]
enum Stage {
    Record,
    Links,
    /// Collects the harvest sources of the connector, which nothing can use without it.
    Sources(PrefixPages),
    Delete,
}

/// Removes a connector, its secret and its harvest sources together unless a link uses it; a
/// second delete is not found.
#[derive(Debug, PartialEq)]
pub struct DeleteRepositoryOperation {
    group_id: GroupId,
    connector_id: Ulid,
    stage: Stage,
    deletes: Vec<(&'static str, Key)>,
}

impl DeleteRepositoryOperation {
    pub fn new(group_id: GroupId, connector_id: Ulid) -> Self {
        Self {
            group_id,
            connector_id,
            stage: Stage::Record,
            deletes: vec![
                (
                    CONNECTOR_INDEX_KEYSPACE,
                    connector_key(group_id, connector_id),
                ),
                (
                    CONNECTOR_SECRET_KEYSPACE,
                    connector_secret_key(connector_id),
                ),
            ],
        }
    }
}

impl Operation for DeleteRepositoryOperation {
    type Output = ();
    type Error = UpdateConnectorError;

    fn first(&mut self) -> Result<Next<()>, UpdateConnectorError> {
        Ok(Next::Call(rows::read_row(
            CONNECTOR_INDEX_KEYSPACE,
            connector_key(self.group_id, self.connector_id),
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, UpdateConnectorError> {
        match std::mem::replace(&mut self.stage, Stage::Delete) {
            Stage::Record => {
                let record = result.value()?.ok_or(UpdateConnectorError::NotFound)?;
                RepositoryConnector::from_bytes(&record)
                    .map_err(|_| UpdateConnectorError::Unexpected)?;
                self.stage = Stage::Links;
                Ok(Next::Call(IoCall::Page {
                    space: LINK_CONNECTOR_KEYSPACE,
                    prefix: ByteView::from(self.connector_id.to_bytes().to_vec()),
                    after: None,
                    limit: 1,
                }))
            }
            Stage::Links => {
                if !result.page()?.0.is_empty() {
                    return Err(UpdateConnectorError::InUse);
                }
                let prefix = source_prefix(self.group_id);
                let pages = PrefixPages::new(HARVEST_SOURCE_KEYSPACE, prefix, HARVEST_PAGE_SIZE);
                let call = pages.call();
                self.stage = Stage::Sources(pages);
                Ok(Next::Call(call))
            }
            Stage::Sources(mut pages) => {
                for (key, value) in pages.take(result)? {
                    let source = HarvestSource::from_bytes(&value);
                    if source.is_ok_and(|source| source.connector_id == self.connector_id) {
                        self.deletes.push((HARVEST_SOURCE_KEYSPACE, key));
                    }
                }
                if !pages.done() {
                    let call = pages.call();
                    self.stage = Stage::Sources(pages);
                    return Ok(Next::Call(call));
                }
                Ok(Next::Call(IoCall::Delete(std::mem::take(
                    &mut self.deletes,
                ))))
            }
            Stage::Delete => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harvest::create_source::source_id;
    use crate::harvest::read_connector::ListRepositoryOperation;
    use crate::harvest::repository::{parse_source_read, read_source_effect};
    use crate::harvest::update_connector::tests::{add_source, context, create, create_oai};
    use aruna_core::effects::StorageEffect;
    use aruna_core::events::{Event, StorageEvent};
    use aruna_core::handle::Handle;
    use aruna_runner::driver::drive;

    #[tokio::test]
    async fn delete_scoped_group() {
        let (_dir, context) = context();
        let group_id = Ulid::generate();
        let connector = create(&context, group_id).await;
        let other = drive(
            DeleteRepositoryOperation::new(Ulid::generate(), connector.connector_id),
            &context,
        )
        .await;
        assert_eq!(other.unwrap_err(), UpdateConnectorError::NotFound);

        drive(
            DeleteRepositoryOperation::new(group_id, connector.connector_id),
            &context,
        )
        .await
        .unwrap();
        let listed = drive(ListRepositoryOperation::new(group_id), &context)
            .await
            .unwrap();
        assert!(listed.is_empty());
        let again = drive(
            DeleteRepositoryOperation::new(group_id, connector.connector_id),
            &context,
        )
        .await;
        assert_eq!(again.unwrap_err(), UpdateConnectorError::NotFound);
    }

    #[tokio::test]
    async fn delete_drops_sources() {
        let (_dir, context) = context();
        let group_id = Ulid::generate();
        let removed = create_oai(&context, group_id, "one", "https://zenodo.org/oai2d").await;
        let kept = create_oai(&context, group_id, "two", "https://dryad.example/oai").await;
        add_source(&context, &removed).await;
        add_source(&context, &kept).await;
        drive(
            DeleteRepositoryOperation::new(group_id, removed.connector_id),
            &context,
        )
        .await
        .unwrap();
        for (connector, stays) in [(removed, false), (kept, true)] {
            let source = source_id(connector.connector_id, "zenodo");
            let read = context
                .storage_handle
                .send_effect(read_source_effect(group_id, source, None))
                .await;
            assert_eq!(parse_source_read(read).unwrap().is_some(), stays);
        }
    }

    #[tokio::test]
    async fn keeps_linked_connector() {
        let (_dir, context) = context();
        let group_id = Ulid::generate();
        let connector = create(&context, group_id).await.connector_id;
        let key = aruna_core::repository::link::connector_link_key(connector, Ulid::generate());
        let written = context
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: LINK_CONNECTOR_KEYSPACE,
                key: ByteView::from(key.clone()),
                value: ByteView::from(Ulid::generate().to_bytes().to_vec()),
                txn_id: None,
            })
            .await;
        assert!(matches!(
            written,
            Event::Storage(StorageEvent::WriteResult { .. })
        ));
        let refused = drive(
            DeleteRepositoryOperation::new(group_id, connector),
            &context,
        )
        .await;
        assert_eq!(refused.unwrap_err(), UpdateConnectorError::InUse);
        context
            .storage_handle
            .send_storage_effect(StorageEffect::Delete {
                key_space: LINK_CONNECTOR_KEYSPACE,
                key: ByteView::from(key),
                txn_id: None,
            })
            .await;
        drive(
            DeleteRepositoryOperation::new(group_id, connector),
            &context,
        )
        .await
        .unwrap();
    }
}
