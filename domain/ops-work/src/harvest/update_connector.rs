//! Replaces or deletes a repository connector and its secret in one transaction.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::time::{Duration, SystemTime};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::StorageError;
use aruna_core::keyspaces::{
    CONNECTOR_INDEX_KEYSPACE, CONNECTOR_SECRET_KEYSPACE, HARVEST_SOURCE_KEYSPACE,
    LINK_CONNECTOR_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{self, PrefixPages};
use aruna_core::structs::execution::harvest::{
    HarvestSource, RepositoryConnector, RepositoryConnectorKind,
};
use aruna_core::structs::execution::source_connector::SourceConnectorSecret;
use aruna_core::structs::identity::group_delete::{GroupWriteError, check_group_write};
use aruna_core::types::{GroupId, Key, Value};
use byteview::ByteView;
use thiserror::Error;
use ulid::Ulid;

use crate::harvest::create_connector::{CreateConnectorError, validate_connector};
use crate::harvest::read_connector::ConnectorView;
use crate::harvest::repository::{HARVEST_PAGE_SIZE, source_prefix};
use aruna_ops_data::connectors::harvest_rows::{
    connector_key, connector_secret_key, connector_writes,
};
use aruna_ops_identity::groups::fence::group_fence_key;

#[derive(Clone, PartialEq, Eq)]
pub struct UpdateConnectorInput {
    pub group_id: GroupId,
    pub connector_id: Ulid,
    pub name: String,
    pub kind: RepositoryConnectorKind,
    pub endpoint: String,
    pub public_config: HashMap<String, String>,
    /// `None` keeps the stored secret; an empty map removes it.
    pub secret_config: Option<HashMap<String, String>>,
}

/// Shows only the secret keys; the values are live credentials.
impl std::fmt::Debug for UpdateConnectorInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpdateConnectorInput")
            .field("group_id", &self.group_id)
            .field("connector_id", &self.connector_id)
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("endpoint", &self.endpoint)
            .field("public_config", &self.public_config)
            .field(
                "secret_keys",
                &self
                    .secret_config
                    .as_ref()
                    .map(|config| config.keys().collect::<Vec<_>>()),
            )
            .finish()
    }
}

#[derive(Debug, Error, PartialEq)]
pub enum UpdateConnectorError {
    #[error(transparent)]
    Invalid(#[from] CreateConnectorError),
    #[error(transparent)]
    GroupWrite(#[from] GroupWriteError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("repository connector not found")]
    NotFound,
    #[error("a changed endpoint needs a new secret or an explicit secret removal")]
    SecretEndpoint,
    #[error("repository connector is used by repository links or harvest sources")]
    InUse,
    #[error("a repository connector keeps its kind; register a new connector instead")]
    KindChanged,
    #[error("unexpected event while changing a repository connector")]
    Unexpected,
}

impl From<IoError> for UpdateConnectorError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.into())
    }
}

/// The call an update waits for.
#[derive(Debug, PartialEq)]
enum Stage {
    Read,
    Links,
    Sources(PrefixPages),
    /// The write, then the secret row removal it may need.
    Write(Vec<(&'static str, Key)>),
    Delete,
}

/// Replaces the public definition; the id, group, creator and creation time are kept.
#[derive(Debug, PartialEq)]
pub struct UpdateRepositoryOperation {
    input: UpdateConnectorInput,
    stage: Stage,
    existing: Option<(RepositoryConnector, bool)>,
    view: Option<ConnectorView>,
    now_ms: u64,
}

impl UpdateRepositoryOperation {
    pub fn new(input: UpdateConnectorInput) -> Self {
        Self {
            input,
            stage: Stage::Read,
            existing: None,
            view: None,
            now_ms: 0,
        }
    }

    /// Validates the stored record and checks links before an endpoint change.
    fn apply(
        &mut self,
        [record, fence, secret]: [Option<Value>; 3],
    ) -> Result<Next<ConnectorView>, UpdateConnectorError> {
        check_group_write(fence.as_deref())?;
        let record = record.ok_or(UpdateConnectorError::NotFound)?;
        let existing = RepositoryConnector::from_bytes(&record).map_err(GroupWriteError::from)?;
        let stored = secret.is_some();
        if existing.kind != self.input.kind {
            return Err(UpdateConnectorError::KindChanged);
        }
        if existing.endpoint != self.input.endpoint {
            self.existing = Some((existing, stored));
            self.stage = Stage::Links;
            return Ok(Next::Call(IoCall::Page {
                space: LINK_CONNECTOR_KEYSPACE,
                prefix: ByteView::from(self.input.connector_id.to_bytes().to_vec()),
                after: None,
                limit: 1,
            }));
        }
        self.write(existing, stored)
    }

    /// Writes the replacement connector and its secret after every guard passed.
    fn write(
        &mut self,
        existing: RepositoryConnector,
        stored: bool,
    ) -> Result<Next<ConnectorView>, UpdateConnectorError> {
        if stored && self.input.secret_config.is_none() && existing.endpoint != self.input.endpoint
        {
            return Err(UpdateConnectorError::SecretEndpoint);
        }
        let now = SystemTime::UNIX_EPOCH + Duration::from_millis(self.now_ms);
        let connector = RepositoryConnector {
            name: self.input.name.clone(),
            kind: self.input.kind,
            endpoint: self.input.endpoint.clone(),
            public_config: self.input.public_config.clone(),
            updated_at: now,
            ..existing
        };
        let secret = self
            .input
            .secret_config
            .clone()
            .and_then(|config| SourceConnectorSecret::new(connector.connector_id, config, now));
        let has_secret_config = match &self.input.secret_config {
            None => stored,
            Some(_) => secret.is_some(),
        };
        let mut deletes = Vec::new();
        if stored && !has_secret_config {
            deletes.push((
                CONNECTOR_SECRET_KEYSPACE,
                connector_secret_key(connector.connector_id),
            ));
        }
        let writes =
            connector_writes(&connector, secret.as_ref()).map_err(GroupWriteError::from)?;
        self.view = Some(ConnectorView {
            connector,
            has_secret_config,
        });
        self.stage = Stage::Write(deletes);
        Ok(Next::Call(IoCall::Write(writes)))
    }
}

impl Operation for UpdateRepositoryOperation {
    type Output = ConnectorView;
    type Error = UpdateConnectorError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Result<Next<Self::Output>, UpdateConnectorError> {
        validate_connector(
            &self.input.name,
            self.input.kind,
            &self.input.endpoint,
            &self.input.public_config,
            self.input.secret_config.as_ref().unwrap_or(&HashMap::new()),
        )?;
        let (group_id, connector_id) = (self.input.group_id, self.input.connector_id);
        Ok(Next::Call(IoCall::Read(vec![
            (
                CONNECTOR_INDEX_KEYSPACE,
                connector_key(group_id, connector_id),
            ),
            group_fence_key(group_id),
            (
                CONNECTOR_SECRET_KEYSPACE,
                connector_secret_key(connector_id),
            ),
        ])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, UpdateConnectorError> {
        match std::mem::replace(&mut self.stage, Stage::Delete) {
            Stage::Read => self.apply(rows::values::<3>(result)?),
            Stage::Links => {
                if !result.page()?.0.is_empty() {
                    return Err(UpdateConnectorError::InUse);
                }
                let prefix = source_prefix(self.input.group_id);
                let pages = PrefixPages::new(HARVEST_SOURCE_KEYSPACE, prefix, HARVEST_PAGE_SIZE);
                let call = pages.call();
                self.stage = Stage::Sources(pages);
                Ok(Next::Call(call))
            }
            Stage::Sources(mut pages) => {
                for (_, value) in pages.take(result)? {
                    let source =
                        HarvestSource::from_bytes(&value).map_err(GroupWriteError::from)?;
                    if source.connector_id == self.input.connector_id {
                        return Err(UpdateConnectorError::InUse);
                    }
                }
                if !pages.done() {
                    let call = pages.call();
                    self.stage = Stage::Sources(pages);
                    return Ok(Next::Call(call));
                }
                let (existing, stored) = self
                    .existing
                    .take()
                    .ok_or(UpdateConnectorError::Unexpected)?;
                self.write(existing, stored)
            }
            Stage::Write(deletes) => {
                result.done()?;
                Ok(Next::Call(IoCall::Delete(deletes)))
            }
            Stage::Delete => {
                result.done()?;
                self.view
                    .take()
                    .map(Next::Done)
                    .ok_or(UpdateConnectorError::Unexpected)
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::harvest::create_connector::{CreateConnectorInput, CreateConnectorOperation};
    use crate::harvest::read_connector::GetRepositoryOperation;
    use aruna_runner::driver::{DriverContext, drive};
    use aruna_storage::storage;
    use tempfile::{TempDir, tempdir};

    pub(crate) fn context() -> (TempDir, DriverContext) {
        let dir = tempdir().unwrap();
        let storage_handle = storage::memory::MemoryStorage::open();
        let context = DriverContext {
            storage_handle,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        };
        (dir, context)
    }

    pub(crate) async fn create(context: &DriverContext, group_id: GroupId) -> RepositoryConnector {
        drive(
            CreateConnectorOperation::new(CreateConnectorInput {
                group_id,
                created_by: Default::default(),
                name: "zenodo".into(),
                kind: RepositoryConnectorKind::Invenio,
                endpoint: "https://zenodo.org/api/".into(),
                public_config: HashMap::new(),
                secret_config: HashMap::from([("token".into(), "t".into())]),
            }),
            context,
        )
        .await
        .unwrap()
        .connector
    }

    fn update(connector: &RepositoryConnector, endpoint: &str) -> UpdateConnectorInput {
        UpdateConnectorInput {
            group_id: connector.group_id,
            connector_id: connector.connector_id,
            name: "renamed".into(),
            kind: RepositoryConnectorKind::Invenio,
            endpoint: endpoint.into(),
            public_config: HashMap::from([("community".into(), "c".into())]),
            secret_config: None,
        }
    }

    #[tokio::test]
    async fn update_secret_rules() {
        let (_dir, context) = context();
        let connector = create(&context, Ulid::generate()).await;

        let kept = drive(
            UpdateRepositoryOperation::new(update(&connector, &connector.endpoint)),
            &context,
        )
        .await
        .unwrap();
        assert!(kept.has_secret_config);
        assert_eq!(kept.connector.name, "renamed");
        assert_eq!(kept.connector.created_at, connector.created_at);

        let moved = drive(
            UpdateRepositoryOperation::new(update(&connector, "https://other.example/api/")),
            &context,
        )
        .await;
        assert_eq!(moved.unwrap_err(), UpdateConnectorError::SecretEndpoint);

        let rekinded = drive(
            UpdateRepositoryOperation::new(UpdateConnectorInput {
                kind: RepositoryConnectorKind::OaiPmh,
                public_config: HashMap::new(),
                secret_config: Some(HashMap::new()),
                ..update(&connector, &connector.endpoint)
            }),
            &context,
        )
        .await;
        assert_eq!(rekinded.unwrap_err(), UpdateConnectorError::KindChanged);

        let removed = drive(
            UpdateRepositoryOperation::new(UpdateConnectorInput {
                secret_config: Some(HashMap::new()),
                ..update(&connector, "https://other.example/api/")
            }),
            &context,
        )
        .await
        .unwrap();
        assert!(!removed.has_secret_config);
        let read = drive(
            GetRepositoryOperation::new(connector.group_id, connector.connector_id),
            &context,
        )
        .await
        .unwrap();
        assert!(!read.has_secret_config);
        assert_eq!(read.connector.endpoint, "https://other.example/api/");
    }

    #[tokio::test]
    async fn invenio_token_bound() {
        use aruna_core::repository::invenio::REFERENCE_GROUP;
        use aruna_core::structs::execution::source_access::ResolvedSourceAccess;
        use aruna_core::structs::execution::source_connector::SourceConnectorKind;
        use aruna_core::structs::execution::staging::{StagingStrategy, VersionSourceBinding};
        use aruna_ops_data::connectors::resolver::{ResolveBindingInput, ResolveBindingOperation};
        let (_dir, context) = context();
        let vault = aruna_core::node::vault::NodeVaultKey::random();
        context.storage_handle.open_vault(vault);
        let group_id = Ulid::generate();
        let connector = drive(
            CreateConnectorOperation::new(CreateConnectorInput {
                group_id,
                created_by: Default::default(),
                name: "zenodo".into(),
                kind: RepositoryConnectorKind::Invenio,
                endpoint: "https://zenodo.org/api/".into(),
                public_config: HashMap::new(),
                secret_config: HashMap::from([("token".into(), "old".into())]),
            }),
            &context,
        )
        .await
        .unwrap()
        .connector;
        let source = VersionSourceBinding {
            strategy: StagingStrategy::Reference,
            descriptor: aruna_core::structs::execution::staging::PortableSourceDescriptor {
                kind: SourceConnectorKind::Invenio,
                public_config: HashMap::from([
                    ("endpoint".into(), "https://zenodo.org/api/".into()),
                    (REFERENCE_GROUP.into(), group_id.to_string()),
                ]),
                source_path: "content".into(),
                version_selector: None,
                capabilities: Vec::new(),
                origin_node_id: None,
                namespace: None,
                root: None,
            },
            connector_id: Some(connector.connector_id),
            mirrors: Vec::new(),
        };
        let token = |access: ResolvedSourceAccess| {
            let ResolvedSourceAccess::OpenDal { config, .. } = access;
            config.get("token").cloned()
        };
        let resolve = || {
            ResolveBindingOperation::new(ResolveBindingInput {
                source: source.clone(),
                group_id: None,
            })
        };
        let bound = drive(resolve(), &context).await.unwrap();
        assert_eq!(token(bound).as_deref(), Some("old"));

        drive(
            UpdateRepositoryOperation::new(UpdateConnectorInput {
                group_id,
                connector_id: connector.connector_id,
                name: "moved".into(),
                kind: RepositoryConnectorKind::Invenio,
                endpoint: "https://other.example/api/".into(),
                public_config: HashMap::new(),
                secret_config: Some(HashMap::from([("token".into(), "new".into())])),
            }),
            &context,
        )
        .await
        .unwrap();
        let moved = drive(resolve(), &context).await.unwrap();
        assert_eq!(token(moved), None);
    }

    pub(crate) async fn create_oai(
        context: &DriverContext,
        group_id: GroupId,
        name: &str,
        endpoint: &str,
    ) -> RepositoryConnector {
        drive(
            CreateConnectorOperation::new(CreateConnectorInput {
                group_id,
                created_by: Default::default(),
                name: name.into(),
                kind: RepositoryConnectorKind::OaiPmh,
                endpoint: endpoint.into(),
                public_config: HashMap::new(),
                secret_config: HashMap::new(),
            }),
            context,
        )
        .await
        .unwrap()
        .connector
    }

    pub(crate) async fn add_source(context: &DriverContext, connector: &RepositoryConnector) {
        use crate::harvest::create_source::{CreateSourceInput, CreateSourceOperation};
        use aruna_core::structs::execution::harvest::HarvestSelector;
        drive(
            CreateSourceOperation::new(CreateSourceInput {
                group_id: connector.group_id,
                created_by: Default::default(),
                connector_id: connector.connector_id,
                namespace: "zenodo".into(),
                target_prefix: "imported/zenodo".into(),
                selector: HarvestSelector::default(),
                schedule_interval_ms: None,
            }),
            context,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn linked_endpoint_refused() {
        use aruna_core::effects::StorageEffect;
        use aruna_core::events::{Event, StorageEvent};
        let (_dir, context) = context();
        let connector = create(&context, Ulid::generate()).await;
        let key = aruna_core::repository::link::connector_link_key(
            connector.connector_id,
            Ulid::generate(),
        );
        let written = context
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: LINK_CONNECTOR_KEYSPACE,
                key: ByteView::from(key),
                value: ByteView::from(Ulid::generate().to_bytes().to_vec()),
                txn_id: None,
            })
            .await;
        assert!(matches!(
            written,
            Event::Storage(StorageEvent::WriteResult { .. })
        ));
        let error = drive(
            UpdateRepositoryOperation::new(UpdateConnectorInput {
                secret_config: Some(HashMap::new()),
                ..update(&connector, "https://other.example/api/")
            }),
            &context,
        )
        .await
        .unwrap_err();
        assert_eq!(error, UpdateConnectorError::InUse);
        assert!(error.to_string().contains("repository links"));
        assert!(error.to_string().contains("harvest sources"));
    }

    #[tokio::test]
    async fn linked_fields_editable() {
        use aruna_core::effects::StorageEffect;
        let (_dir, context) = context();
        let connector = create(&context, Ulid::generate()).await;
        let key = aruna_core::repository::link::connector_link_key(
            connector.connector_id,
            Ulid::generate(),
        );
        context
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: LINK_CONNECTOR_KEYSPACE,
                key: ByteView::from(key.clone()),
                value: ByteView::from(Ulid::generate().to_bytes().to_vec()),
                txn_id: None,
            })
            .await;
        let kept = drive(
            UpdateRepositoryOperation::new(update(&connector, &connector.endpoint)),
            &context,
        )
        .await
        .unwrap();
        assert_eq!(kept.connector.name, "renamed");
        context
            .storage_handle
            .send_storage_effect(StorageEffect::Delete {
                key_space: LINK_CONNECTOR_KEYSPACE,
                key: ByteView::from(key),
                txn_id: None,
            })
            .await;
        let moved = drive(
            UpdateRepositoryOperation::new(UpdateConnectorInput {
                secret_config: Some(HashMap::new()),
                ..update(&connector, "https://other.example/api/")
            }),
            &context,
        )
        .await
        .unwrap();
        assert_eq!(moved.connector.endpoint, "https://other.example/api/");
    }

    #[tokio::test]
    async fn harvest_endpoint_refused() {
        let (_dir, context) = context();
        let connector = create_oai(
            &context,
            Ulid::generate(),
            "oai",
            "https://zenodo.org/oai2d",
        )
        .await;
        add_source(&context, &connector).await;
        let error = drive(
            UpdateRepositoryOperation::new(UpdateConnectorInput {
                group_id: connector.group_id,
                connector_id: connector.connector_id,
                name: "moved".into(),
                kind: RepositoryConnectorKind::OaiPmh,
                endpoint: "https://other.example/oai2d".into(),
                public_config: HashMap::new(),
                secret_config: Some(HashMap::new()),
            }),
            &context,
        )
        .await
        .unwrap_err();
        assert_eq!(error, UpdateConnectorError::InUse);
    }

    #[tokio::test]
    async fn harvest_fields_editable() {
        let (_dir, context) = context();
        let group_id = Ulid::generate();
        let used = create_oai(&context, group_id, "used", "https://zenodo.org/oai2d").await;
        let idle = create_oai(&context, group_id, "idle", "https://dryad.example/oai").await;
        add_source(&context, &used).await;
        let renamed = drive(
            UpdateRepositoryOperation::new(UpdateConnectorInput {
                group_id,
                connector_id: used.connector_id,
                name: "renamed".into(),
                kind: RepositoryConnectorKind::OaiPmh,
                endpoint: used.endpoint.clone(),
                public_config: HashMap::new(),
                secret_config: None,
            }),
            &context,
        )
        .await
        .unwrap();
        assert_eq!(renamed.connector.name, "renamed");
        let moved = drive(
            UpdateRepositoryOperation::new(UpdateConnectorInput {
                group_id,
                connector_id: idle.connector_id,
                name: "moved".into(),
                kind: RepositoryConnectorKind::OaiPmh,
                endpoint: "https://other.example/oai".into(),
                public_config: HashMap::new(),
                secret_config: Some(HashMap::new()),
            }),
            &context,
        )
        .await
        .unwrap();
        assert_eq!(moved.connector.endpoint, "https://other.example/oai");
    }
}
