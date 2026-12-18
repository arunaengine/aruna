//! Resolves a connector reference and source path into usable source access details.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::path::{Component, Path};

use aruna_core::calls::{IoResult, Next};
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::SourceResolutionError;
use aruna_core::events::{Event, StorageEvent, SubOperationEvent};
use aruna_core::keyspaces::{OFFERED_DIRECTORY_KEYSPACE, SOURCE_INDEX_KEYSPACE};
use aruna_core::operation::{Operation, boxed_suboperation};
use aruna_core::repository::invenio::REFERENCE_GROUP;
use aruna_core::rows;
use aruna_core::structs::execution::harvest::RepositoryConnectorKind;
use aruna_core::structs::execution::offered_directory::{
    OFFERED_DIRECTORY_BUCKET, OFFERED_DIRECTORY_ROOT, OfferedDirectory,
};
use aruna_core::structs::execution::source_access::{
    ResolvedSourceAccess, ResolvedSourceConnector, SOURCE_WEIGHT,
};
use aruna_core::structs::execution::source_connector::{SourceConnector, SourceConnectorKind};
use aruna_core::structs::execution::staging::{StagingStrategy, VersionSourceBinding};
use aruna_core::types::{GroupId, TxnId};
use ulid::Ulid;

use crate::connectors::harvest_rows::INVENIO_TOKEN;
use crate::connectors::repository::{
    iter_connectors_effect, parse_connector_iter, parse_secret_read, read_secret_effect,
    source_connector_key,
};
use crate::connectors::root_record::{parse_root, read_root};
use aruna_core::native_reference::{NATIVE_RELATIONSHIP_ID, ORIGIN_NODE_ID};
use aruna_core::storage_read::decode_row;
use aruna_core::structs::storage::distribution::source_root::RootEntry;

/// Names the distributed bucket whose holders keep the bytes of a record-only version.
pub const NATIVE_SET_ID: &str = "set_id";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolveConnectorInput {
    pub group_id: GroupId,
    pub connector_id: Ulid,
    pub source_path: String,
    pub allow_root: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolveBindingInput {
    pub source: VersionSourceBinding,
    /// The group whose connector of the same source root reads a reference that names no
    /// connector, as a member of a distributed bucket receives it.
    pub group_id: Option<GroupId>,
}

#[derive(Debug, PartialEq)]
pub struct ResolveConnectorOperation {
    input: ResolveConnectorInput,
    connector: Option<SourceConnector>,
}

impl Operation for ResolveConnectorOperation {
    type Output = ResolvedSourceConnector;
    type Error = SourceResolutionError;

    fn first(&mut self) -> Result<Next<Self::Output>, SourceResolutionError> {
        validate_source_path(&self.input.source_path, self.input.allow_root)?;
        Ok(Next::Call(rows::read_row(
            SOURCE_INDEX_KEYSPACE,
            source_connector_key(self.input.group_id, self.input.connector_id),
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, SourceResolutionError> {
        let Some(connector) = self.connector.take() else {
            let connector = decode_row(result.value()?, SourceConnector::from_bytes)?;
            self.connector = Some(connector.ok_or(SourceResolutionError::NotFound)?);
            let read = read_secret_effect(self.input.connector_id, None);
            return Ok(Next::Call(read.into()));
        };
        let secret = parse_secret_read(result.event()?, self.input.connector_id)?;
        let access = build_source_access(
            connector.kind,
            &connector.public_config,
            secret.clone().map(|secret| secret.secret_config),
            &self.input.source_path,
            None,
            self.input.allow_root,
        )?;
        Ok(Next::Done(ResolvedSourceConnector {
            connector,
            secret_fingerprint: secret.as_ref().map(secret_fingerprint),
            access,
        }))
    }
}

impl ResolveConnectorOperation {
    pub fn new(input: ResolveConnectorInput) -> Self {
        Self {
            input,
            connector: None,
        }
    }
}

#[derive(Debug, PartialEq)]
pub struct ResolveBindingOperation {
    input: ResolveBindingInput,
    state: ResolveBindingState,
    pages: usize,
    /// The current weight hint of the connector matched by source root, passed to the reader.
    matched_weight: Option<String>,
}

/// Connector pages one source root match reads; a group has few connectors.
const MATCH_PAGES: usize = 8;

/// The call a binding resolution waits for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ResolveBindingState {
    /// Reads the root record a stored compact binding names, to put its settings back.
    ReadRoot,
    /// Looks for a connector of the group with the reference's source root.
    MatchConnector,
    ReadSecret,
    ReadOfferedDirectory,
    ReadRepository,
    ReadRepositorySecret,
}

impl Operation for ResolveBindingOperation {
    type Output = ResolvedSourceAccess;
    type Error = SourceResolutionError;

    fn first(&mut self) -> Resolved {
        self.resolve()
    }

    fn next(&mut self, result: IoResult) -> Resolved {
        let event = result.event()?;
        match self.state {
            ResolveBindingState::ReadRoot => self.root_read(event),
            ResolveBindingState::MatchConnector => self.matched(event),
            ResolveBindingState::ReadSecret => self.secret_read(event),
            ResolveBindingState::ReadOfferedDirectory => Ok(Next::Done(resolve_offered_access(
                &self.input.source,
                event,
            )?)),
            ResolveBindingState::ReadRepository => self.repository_read(event),
            ResolveBindingState::ReadRepositorySecret => {
                let secret = crate::connectors::harvest_rows::parse_secret_read(event)?;
                self.finish_repository(secret.map(|secret| secret.secret_config))
            }
        }
    }
}

impl ResolveBindingOperation {
    pub fn new(input: ResolveBindingInput) -> Self {
        Self {
            input,
            state: ResolveBindingState::ReadSecret,
            pages: 0,
            matched_weight: None,
        }
    }

    fn resolve(&mut self) -> Resolved {
        if let Some(digest) = self.input.source.descriptor.root {
            self.state = ResolveBindingState::ReadRoot;
            return call(Effect::Storage(read_root(digest, None)));
        }
        match self.input.source.descriptor.kind {
            SourceConnectorKind::ArunaNative => {
                return Ok(Next::Done(build_binding_access(&self.input.source, None)?));
            }
            SourceConnectorKind::LocalDirectory => {
                self.state = ResolveBindingState::ReadOfferedDirectory;
                return call(read_offered_effect(&self.input.source)?);
            }
            SourceConnectorKind::Invenio => {
                let source = &self.input.source;
                let bound = source.descriptor.public_config.get(REFERENCE_GROUP);
                let bound = bound.is_some_and(|group| Ulid::from_string(group).is_ok());
                let received = source.connector_id.is_none() && self.input.group_id.is_some();
                // Connector ids are node-local, so a member asks without a token.
                if received && bound && source.strategy == StagingStrategy::Reference {
                    return self.finish_repository(None);
                }
                self.state = ResolveBindingState::ReadRepository;
                return call(repository_read_effect(&self.input.source)?);
            }
            _ => {}
        }
        if self.input.source.connector_id.is_none()
            && let Some(group_id) = self.input.group_id
        {
            self.state = ResolveBindingState::MatchConnector;
            self.pages = 1;
            return call(iter_connectors_effect(group_id, None, None));
        }
        self.read_secret()
    }

    fn read_secret(&mut self) -> Resolved {
        self.state = ResolveBindingState::ReadSecret;
        call(binding_secret_effect(&self.input.source, None)?)
    }

    /// Takes the group's connector with the reference's source root: the same kind, public
    /// configuration and login namespace. The path stays the reference's own.
    fn matched(&mut self, event: Event) -> Resolved {
        let (connectors, next) = parse_connector_iter(event)?;
        let descriptor = &self.input.source.descriptor;
        let matched = connectors.iter().find(|connector| {
            connector.kind == descriptor.kind
                && connector.source_config() == descriptor.public_config
                && connector.namespace == descriptor.namespace
        });
        if let Some(connector) = matched {
            self.input.source.connector_id = Some(connector.connector_id);
            self.matched_weight = connector.public_config.get(SOURCE_WEIGHT).cloned();
            return self.read_secret();
        }
        match (next, self.input.group_id) {
            (Some(next), Some(group_id)) if self.pages < MATCH_PAGES => {
                self.pages += 1;
                call(iter_connectors_effect(group_id, Some(next), None))
            }
            _ => Err(SourceResolutionError::ResolveFailed),
        }
    }

    fn root_read(&mut self, event: Event) -> Resolved {
        let root = parse_root(event)?.ok_or(SourceResolutionError::ResolveFailed)?;
        let full = RootEntry::hydrate(&self.input.source, &root)?;
        self.input.source = full.ok_or(SourceResolutionError::ResolveFailed)?;
        self.resolve()
    }

    fn secret_read(&mut self, event: Event) -> Resolved {
        let mut access = resolve_binding_access(&self.input.source, event)?;
        if let Some(weight) = self.matched_weight.take() {
            let ResolvedSourceAccess::OpenDal { config, .. } = &mut access;
            config.insert(SOURCE_WEIGHT.to_string(), weight);
        }
        Ok(Next::Done(access))
    }

    /// The token is used only while the connector still points at the bound endpoint,
    /// so a connector moved to another host never sends its new token to the old one.
    fn repository_read(&mut self, event: Event) -> Resolved {
        let connector = crate::connectors::harvest_rows::parse_connector_read(event)?;
        let bound = self.input.source.descriptor.public_config.get("endpoint");
        match (connector, self.input.source.connector_id) {
            (Some(connector), Some(connector_id))
                if connector.kind == RepositoryConnectorKind::Invenio
                    && bound.is_some_and(|bound| same_endpoint(bound, &connector.endpoint)) =>
            {
                self.state = ResolveBindingState::ReadRepositorySecret;
                call(crate::connectors::harvest_rows::read_secret_effect(
                    connector_id,
                    None,
                ))
            }
            _ => self.finish_repository(None),
        }
    }

    fn finish_repository(&mut self, secret: Option<HashMap<String, String>>) -> Resolved {
        let secret = secret.map(|mut secret| {
            secret.retain(|key, _| key == INVENIO_TOKEN);
            secret
        });
        Ok(Next::Done(build_binding_access(
            &self.input.source,
            secret,
        )?))
    }
}

/// Resolves the connector of a source path below its root.
pub fn resolve_call(
    group_id: aruna_core::types::GroupId,
    connector_id: ulid::Ulid,
    source_path: String,
) -> aruna_core::calls::IoCall {
    let input = ResolveConnectorInput {
        group_id,
        connector_id,
        source_path,
        allow_root: false,
    };
    aruna_core::calls::IoCall::from(resolve_connector_effect(input))
}

pub fn resolve_connector_effect(input: ResolveConnectorInput) -> Effect {
    Effect::SubOperation(boxed_suboperation(
        ResolveConnectorOperation::new(input),
        |result| {
            Event::SubOperation(SubOperationEvent::SourceConnectorResolved {
                result: Box::new(result),
            })
        },
    ))
}

pub fn resolve_binding_effect(input: ResolveBindingInput) -> Effect {
    Effect::SubOperation(boxed_suboperation(
        ResolveBindingOperation::new(input),
        |result| {
            Event::SubOperation(SubOperationEvent::VersionAccessResolved {
                result: Box::new(result),
            })
        },
    ))
}

pub fn build_source_access(
    kind: SourceConnectorKind,
    public_config: &HashMap<String, String>,
    secret_config: Option<HashMap<String, String>>,
    source_path: &str,
    version: Option<String>,
    allow_root: bool,
) -> Result<ResolvedSourceAccess, SourceResolutionError> {
    validate_source_path(source_path, allow_root)?;

    if matches!(
        kind,
        SourceConnectorKind::ArunaNative | SourceConnectorKind::ArunaLink
    ) {
        return Err(SourceResolutionError::UnsupportedConnectorKind(kind));
    }

    let mut config = public_config.clone();
    if let Some(secret_config) = secret_config {
        config.extend(secret_config);
    }

    Ok(ResolvedSourceAccess::OpenDal {
        kind,
        config,
        path: source_path.to_string(),
        version,
    })
}

pub fn resolve_inline_access(
    kind: SourceConnectorKind,
    public_config: &HashMap<String, String>,
    secret_config: HashMap<String, String>,
) -> Result<ResolvedSourceAccess, SourceResolutionError> {
    build_source_access(kind, public_config, Some(secret_config), "", None, true)
}

pub fn secret_fingerprint(
    secret: &aruna_core::structs::execution::source_connector::SourceConnectorSecret,
) -> [u8; 16] {
    let mut entries = secret.secret_config.iter().collect::<Vec<_>>();
    entries.sort_unstable_by_key(|(key, _)| *key);

    let mut hasher = blake3::Hasher::new();
    for (key, value) in entries {
        hasher.update(&(key.len() as u64).to_le_bytes());
        hasher.update(key.as_bytes());
        hasher.update(&(value.len() as u64).to_le_bytes());
        hasher.update(value.as_bytes());
    }

    let hash = hasher.finalize();
    let mut fingerprint = [0u8; 16];
    fingerprint.copy_from_slice(&hash.as_bytes()[..16]);
    fingerprint
}

pub fn build_binding_access(
    source: &VersionSourceBinding,
    secret_config: Option<HashMap<String, String>>,
) -> Result<ResolvedSourceAccess, SourceResolutionError> {
    if source.descriptor.kind == SourceConnectorKind::ArunaNative {
        return build_native_access(source);
    }
    // An offered directory resolves only against this device's own registration,
    // which needs a storage read, so the operation owns that path.
    if source.descriptor.kind == SourceConnectorKind::LocalDirectory {
        return Err(SourceResolutionError::UnsupportedConnectorKind(
            SourceConnectorKind::LocalDirectory,
        ));
    }

    build_source_access(
        source.descriptor.kind,
        &source.descriptor.public_config,
        secret_config,
        &source.descriptor.source_path,
        source_binding_version(source)?,
        false,
    )
}

/// Reads the device-local registration a local-directory binding names. The
/// binding carries the offered bucket, never a path: the root exists only here.
pub fn read_offered_effect(source: &VersionSourceBinding) -> Result<Effect, SourceResolutionError> {
    if source.strategy != StagingStrategy::Reference || source.connector_id.is_some() {
        return Err(SourceResolutionError::ResolveFailed);
    }
    validate_source_path(&source.descriptor.source_path, false)?;
    let bucket = source
        .descriptor
        .public_config
        .get(OFFERED_DIRECTORY_BUCKET)
        .filter(|bucket| !bucket.is_empty())
        .ok_or(SourceResolutionError::ResolveFailed)?;
    Ok(Effect::Storage(StorageEffect::Read {
        key_space: OFFERED_DIRECTORY_KEYSPACE,
        key: bucket.as_bytes().into(),
        txn_id: None,
    }))
}

pub fn binding_secret_effect(
    source: &VersionSourceBinding,
    txn_id: Option<TxnId>,
) -> Result<Effect, SourceResolutionError> {
    let Some(connector_id) = source.connector_id else {
        return Err(SourceResolutionError::ResolveFailed);
    };

    Ok(read_secret_effect(connector_id, txn_id))
}

pub fn resolve_binding_access(
    source: &VersionSourceBinding,
    event: Event,
) -> Result<ResolvedSourceAccess, SourceResolutionError> {
    let Some(connector_id) = source.connector_id else {
        return Err(SourceResolutionError::ResolveFailed);
    };
    let secret = parse_secret_read(event, connector_id).map_err(SourceResolutionError::from)?;

    build_binding_access(source, secret.map(|secret| secret.secret_config))
}

pub fn validate_source_path(path: &str, allow_root: bool) -> Result<(), SourceResolutionError> {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return allow_root
            .then_some(())
            .ok_or(SourceResolutionError::InvalidSourcePath);
    }

    let mut has_normal_component = false;
    for component in Path::new(trimmed).components() {
        match component {
            Component::Normal(_) => has_normal_component = true,
            Component::CurDir
            | Component::ParentDir
            | Component::RootDir
            | Component::Prefix(_) => {
                return Err(SourceResolutionError::InvalidSourcePath);
            }
        }
    }

    has_normal_component
        .then_some(())
        .ok_or(SourceResolutionError::InvalidSourcePath)
}

type Resolved = Result<Next<ResolvedSourceAccess>, SourceResolutionError>;

/// Passes `effect` through as the next call.
fn call(effect: Effect) -> Resolved {
    Ok(Next::Call(effect.into()))
}

fn build_native_access(
    source: &VersionSourceBinding,
) -> Result<ResolvedSourceAccess, SourceResolutionError> {
    if source.strategy != StagingStrategy::Reference || source.connector_id.is_some() {
        return Err(SourceResolutionError::ResolveFailed);
    }
    validate_source_path(&source.descriptor.source_path, false)?;
    let (bucket, key) = source
        .descriptor
        .source_path
        .split_once('/')
        .filter(|(bucket, key)| !bucket.is_empty() && !key.is_empty())
        .ok_or(SourceResolutionError::InvalidSourcePath)?;
    if bucket.contains('/') || key.trim().is_empty() {
        return Err(SourceResolutionError::InvalidSourcePath);
    }

    let relationship_id = source
        .descriptor
        .public_config
        .get(NATIVE_RELATIONSHIP_ID)
        .and_then(|value| Ulid::from_string(value).ok())
        .ok_or(SourceResolutionError::ResolveFailed)?;
    let origin_node_id = source
        .descriptor
        .origin_node_id
        .ok_or(SourceResolutionError::ResolveFailed)?;
    let version = source
        .descriptor
        .version_selector
        .as_deref()
        .and_then(|selector| selector.strip_prefix("version:"))
        .and_then(|value| Ulid::from_string(value.trim()).ok())
        .ok_or(SourceResolutionError::ResolveFailed)?;

    let mut config = source.descriptor.public_config.clone();
    config.insert(
        NATIVE_RELATIONSHIP_ID.to_string(),
        relationship_id.to_string(),
    );
    config.insert(ORIGIN_NODE_ID.to_string(), origin_node_id.to_string());
    Ok(ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::ArunaNative,
        config,
        path: source.descriptor.source_path.clone(),
        version: Some(version.to_string()),
    })
}

fn resolve_offered_access(
    source: &VersionSourceBinding,
    event: Event,
) -> Result<ResolvedSourceAccess, SourceResolutionError> {
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = event else {
        return Err(SourceResolutionError::ResolveFailed);
    };
    let Some(value) = value else {
        return Err(SourceResolutionError::NotFound);
    };
    let record = OfferedDirectory::from_bytes(&value)?;
    Ok(ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::LocalDirectory,
        config: HashMap::from([(OFFERED_DIRECTORY_ROOT.to_string(), record.root)]),
        path: source.descriptor.source_path.clone(),
        version: None,
    })
}

fn source_binding_version(
    source: &VersionSourceBinding,
) -> Result<Option<String>, SourceResolutionError> {
    let Some(selector) = source
        .descriptor
        .version_selector
        .as_deref()
        .map(str::trim)
        .filter(|selector| !selector.is_empty())
    else {
        return Ok(None);
    };

    if let Some(version) = selector.strip_prefix("version:").map(str::trim) {
        return (!version.is_empty())
            .then(|| Some(version.to_string()))
            .ok_or(SourceResolutionError::ResolveFailed);
    }

    if selector.contains(':') {
        return Err(SourceResolutionError::ResolveFailed);
    }

    Ok(Some(selector.to_string()))
}

fn repository_read_effect(source: &VersionSourceBinding) -> Result<Effect, SourceResolutionError> {
    let (Some(connector_id), Some(group_id)) = (
        source.connector_id,
        source
            .descriptor
            .public_config
            .get(REFERENCE_GROUP)
            .and_then(|group| Ulid::from_string(group).ok()),
    ) else {
        return Err(SourceResolutionError::ResolveFailed);
    };
    if source.strategy != StagingStrategy::Reference {
        return Err(SourceResolutionError::ResolveFailed);
    }
    Ok(crate::connectors::harvest_rows::read_connector_effect(
        group_id,
        connector_id,
        None,
    ))
}

fn same_endpoint(left: &str, right: &str) -> bool {
    left.trim_end_matches('/') == right.trim_end_matches('/')
}

#[cfg(test)]
#[path = "resolver_tests.rs"]
mod tests;
