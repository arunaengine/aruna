//! Deletes a bucket only when it holds no objects, uploads or sync links, and fixes usage.
//! Its keys, holders and provider bucket links go with it; an empty provider bucket may go too.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::s3::usage::{UsageCounterUpdate, UsageUpdateError, schedule_snapshot_publish};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    ABE_DUE_KEYSPACE, ABE_REISSUE_KEYSPACE, ABE_REKEY_KEYSPACE, AUTH_KEYSPACE,
    BACKEND_IMPORT_KEYSPACE, BLOB_CLEANUP_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE,
    BUCKET_CREATION_KEYSPACE, BUCKET_ENCRYPTION_KEYSPACE, BUCKET_HOLDER_KEYSPACE,
    BUCKET_KEY_KEYSPACE, COUNT_QUEUE_KEYSPACE, COVERAGE_COUNT_KEYSPACE, GROUP_ENCRYPTED_KEYSPACE,
    IMPORT_DISCOVERY_KEYSPACE, IMPORT_REMOVAL_KEYSPACE, KEY_COPY_KEYSPACE, LINKED_JOB_KEYSPACE,
    MIGRATION_AHEAD_KEYSPACE, NODE_VAULT_KEYSPACE, RELATIONSHIP_IN_KEYSPACE,
    RELATIONSHIP_OUT_KEYSPACE, RENAME_MOVE_KEYSPACE, RENAME_TOTAL_KEYSPACE, S3_BUCKET_KEYSPACE,
    STORAGE_BACKEND_KEYSPACE, TABLE_BUCKET_KEYSPACE, TABLE_GROUP_KEYSPACE, TABLE_MARKER_KEYSPACE,
    TABLE_RETIREMENT_KEYSPACE, UPLOAD_INVENTORY_KEYSPACE, UPLOAD_KEYSPACE, USAGE_STATS_KEYSPACE,
};
use aruna_core::node::vault::{VaultEntry, VaultPurpose};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::read_row;
use aruna_core::storage_entries::outbox_write_entry;
use aruna_core::structs::execution::notification::{
    NotificationClass, NotificationKind, NotificationOutboxRecord, NotificationRecord,
};
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::backend_import::{BackendImport, ProviderCleanup, RemovalMark};
use aruna_core::structs::storage::blob::{
    BlobCleanupWork, BlobHeadKey, BucketInfo, VersionKey, incarnation,
};
use aruna_core::structs::storage::distribution::DistributionBinding;
use aruna_core::structs::storage::encryption::{BucketEncryption, BucketKeyRecord};
use aruna_core::structs::storage::group_backend::{BUCKET_DELETING, BUCKET_STATE, GroupStorage};
use aruna_core::structs::storage::multipart::MultipartUpload;
use aruna_core::structs::storage::table_bucket::{bucket_prefix, group_key};
use aruna_core::structs::storage::usage::{UsageDelta, usage_bucket_key};
use aruna_core::structs::sync_relationship::{
    SyncRelationship, sync_relationship_key, sync_relationship_prefix,
};
use aruna_core::task::{TaskEffect, TaskKey};
use aruna_core::types::{GroupId, Key, PageRows, Value};
use aruna_core::user::id::UserId;
use thiserror::Error;

use aruna_core::structs::execution::notification::schedule_drain_effect;
use aruna_core::structs::storage::mirror_repair::mirror_delete_entry;

/// The key spaces whose rows of a table bucket sit under its bucket prefix.
const TABLE_ROW_SPACES: [&str; 2] = [TABLE_MARKER_KEYSPACE, TABLE_RETIREMENT_KEYSPACE];
const TABLE_PAGE: usize = 256;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DeleteBucketState {
    ReadBucket,
    CheckCurrentObjects,
    CheckVersions,
    CheckMultipartUploads,
    ScanOutRelationships,
    ScanInRelationships,
    WriteRepairs,
    ReadEncryption,
    ScanKeyRows,
    ScanLinks,
    ReadStorages,
    WriteLinks,
    /// Pages the namespace markers, then the retirement rows, that go with a table bucket.
    ScanTableRows(usize),
    DeleteBucket,
    UpdateUsage,
    /// Queues the drop of the bucket's delete trail with the delete.
    QueueTrail,
    /// Reads the group members whose notices about the bucket go with it.
    ReadMembers,
    QueueNotices,
}

#[derive(Debug, Error, PartialEq)]
pub enum DeleteBucketError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error("Bucket not found")]
    NotFound,
    #[error("Bucket is not empty")]
    NotEmpty,
    #[error(transparent)]
    UsageUpdateError(#[from] UsageUpdateError),
    #[error("DeleteBucket failed")]
    DeleteBucketFailed,
}

impl From<IoError> for DeleteBucketError {
    fn from(error: IoError) -> Self {
        Self::StorageError(error.into())
    }
}

type Turn = Result<Next<()>, DeleteBucketError>;

#[derive(Debug, PartialEq)]
pub struct DeleteBucketOperation {
    now_ms: u64,
    ids: IdMint,
    bucket: String,
    state: DeleteBucketState,
    group_id: Option<GroupId>,
    /// The incarnation of the bucket, whose delete trail goes with it.
    incarnation: u128,
    usage_update: Option<UsageCounterUpdate>,
    relationship_deletes: Vec<(String, Key)>,
    relationships: Vec<SyncRelationship>,
    /// Stable id of an encrypted bucket, whose key rows go with it.
    bucket_id: Option<ulid::Ulid>,
    key_spaces: Vec<&'static str>,
    key_deletes: Vec<(String, Key)>,
    /// Namespace markers and retirement rows, so a bucket created again starts without them.
    table_deletes: Vec<(String, Key)>,
    /// Rules that link this bucket whole to a provider bucket; they go with it.
    links: Vec<BackendImport>,
    /// A set deletion deletes only the member bucket of this binding.
    member: Option<DistributionBinding>,
    /// This node and its realm, set when the group members' notices about the bucket go too.
    notices: Option<(NodeId, RealmId)>,
    notified: bool,
}

impl DeleteBucketOperation {
    const SCAN_LIMIT: usize = 10_000;

    pub fn new(bucket: String) -> Self {
        Self {
            now_ms: 0,
            ids: IdMint::default(),
            bucket,
            state: DeleteBucketState::ReadBucket,
            group_id: None,
            incarnation: 0,
            usage_update: None,
            relationship_deletes: Vec::new(),
            relationships: Vec::new(),
            bucket_id: None,
            key_spaces: Vec::new(),
            key_deletes: Vec::new(),
            table_deletes: Vec::new(),
            links: Vec::new(),
            member: None,
            notices: None,
            notified: false,
        }
    }

    /// Removes, through their inboxes, the notices the members of the group got about the bucket.
    pub fn purge_notices(mut self, origin: Option<(NodeId, RealmId)>) -> Self {
        self.notices = origin;
        self
    }

    /// Deletes the bucket only while it carries `binding`'s set, member and incarnation, read
    /// in the delete transaction; another bucket of the name answers `NotFound`.
    pub fn bound_to(mut self, binding: DistributionBinding) -> Self {
        self.member = Some(binding);
        self
    }

    fn member_matches(&self, info: &BucketInfo) -> bool {
        let Some(member) = self.member.as_ref() else {
            return true;
        };
        info.distribution.as_ref().is_some_and(|binding| {
            (binding.set_id, binding.member_id, binding.incarnation)
                == (member.set_id, member.member_id, member.incarnation)
        })
    }

    fn call(&mut self, state: DeleteBucketState, call: IoCall) -> Turn {
        self.state = state;
        Ok(Next::Call(call))
    }

    fn page(
        &mut self,
        state: DeleteBucketState,
        space: &str,
        prefix: impl Into<Key>,
        (after, limit): (Option<Key>, usize),
    ) -> Turn {
        let page = IoCall::Page {
            space: space.to_string(),
            prefix: prefix.into(),
            after,
            limit,
        };
        self.call(state, page)
    }

    fn handle_bucket_read(&mut self, values: Vec<Option<Value>>) -> Turn {
        let mut values = values.into_iter();
        let (value, creation) = (values.next().flatten(), values.next().flatten());
        let value = value.ok_or(DeleteBucketError::NotFound)?;
        let info = BucketInfo::from_bytes(value.as_ref())?;
        if !self.member_matches(&info) {
            return Err(DeleteBucketError::NotFound);
        }
        self.group_id = Some(info.group_id);
        self.incarnation = incarnation(creation.as_deref());
        let prefix = BlobHeadKey::bucket_prefix(&self.bucket)?;
        let limit = (None, 1);
        let state = DeleteBucketState::CheckCurrentObjects;
        self.page(state, BLOB_HEAD_KEYSPACE, prefix, limit)
    }

    fn objects_checked(&mut self, values: Vec<(Key, Value)>) -> Turn {
        if !values.is_empty() {
            return Err(DeleteBucketError::NotEmpty);
        }
        let prefix = VersionKey::bucket_prefix(&self.bucket)?;
        let limit = (None, 1);
        let state = DeleteBucketState::CheckVersions;
        self.page(state, BLOB_VERSIONS_KEYSPACE, prefix, limit)
    }

    fn handle_versions_checked(&mut self, values: Vec<(Key, Value)>) -> Turn {
        if !values.is_empty() {
            return Err(DeleteBucketError::NotEmpty);
        }
        let state = DeleteBucketState::CheckMultipartUploads;
        // A member bucket's open uploads are all in its set's upload inventory.
        if let Some(member) = self.member.as_ref() {
            let prefix = member.set_id.to_bytes().to_vec();
            return self.page(state, UPLOAD_INVENTORY_KEYSPACE, prefix, (None, 1));
        }
        self.page(state, UPLOAD_KEYSPACE, Vec::new(), (None, usize::MAX))
    }

    fn uploads_checked(&mut self, values: Vec<(Key, Value)>) -> Turn {
        if self.member.is_some() && !values.is_empty() {
            return Err(DeleteBucketError::NotEmpty);
        }
        for (_, value) in values {
            let Ok(upload) = MultipartUpload::from_bytes(value.as_ref()) else {
                continue;
            };
            if upload.bucket == self.bucket {
                return Err(DeleteBucketError::NotEmpty);
            }
        }
        self.scan_relationships(false, None)
    }

    fn scan_relationships(&mut self, incoming: bool, start: Option<Key>) -> Turn {
        let (state, space) = match incoming {
            true => (
                DeleteBucketState::ScanInRelationships,
                RELATIONSHIP_IN_KEYSPACE,
            ),
            false => (
                DeleteBucketState::ScanOutRelationships,
                RELATIONSHIP_OUT_KEYSPACE,
            ),
        };
        let prefix = sync_relationship_prefix(&self.bucket);
        self.page(state, space, prefix, (start, Self::SCAN_LIMIT))
    }

    fn handle_relationship_scan(&mut self, values: Vec<(Key, Value)>, next: Option<Key>) -> Turn {
        let incoming = self.state == DeleteBucketState::ScanInRelationships;
        let key_space = match incoming {
            true => RELATIONSHIP_IN_KEYSPACE,
            false => RELATIONSHIP_OUT_KEYSPACE,
        };
        for (key, value) in values {
            let relationship = SyncRelationship::from_bytes(&value)?;
            if key.as_ref() != sync_relationship_key(&self.bucket, relationship.id).as_slice() {
                let mismatch = "sync relationship key does not match payload".to_string();
                return Err(ConversionError::FromStrError(mismatch).into());
            }
            self.relationship_deletes.push((key_space.to_string(), key));
            if !(self.relationships.iter()).any(|existing| existing.id == relationship.id) {
                self.relationships.push(relationship);
            }
        }
        if let Some(start) = next {
            return self.scan_relationships(incoming, Some(start));
        }
        if !incoming {
            return self.scan_relationships(true, None);
        }
        if self.relationships.is_empty() {
            return self.read_encryption();
        }
        let writes = (self.relationships.iter())
            .map(|relationship| mirror_delete_entry(relationship, self.now_ms))
            .collect::<Result<Vec<_>, _>>()?;
        self.call(DeleteBucketState::WriteRepairs, IoCall::Write(writes))
    }

    fn read_encryption(&mut self) -> Turn {
        let read = read_row(BUCKET_ENCRYPTION_KEYSPACE, self.bucket.as_bytes().to_vec());
        self.call(DeleteBucketState::ReadEncryption, read)
    }

    fn encryption_read(&mut self, value: Option<Value>) -> Turn {
        self.bucket_id = BucketEncryption::from_row(value.as_deref())?.bucket_id;
        self.key_spaces = vec![
            KEY_COPY_KEYSPACE,
            BUCKET_HOLDER_KEYSPACE,
            BUCKET_KEY_KEYSPACE,
        ];
        self.scan_key_rows(None)
    }

    fn scan_key_rows(&mut self, start: Option<Key>) -> Turn {
        let (Some(bucket_id), Some(key_space)) = (self.bucket_id, self.key_spaces.last()) else {
            return self.scan_links(None);
        };
        let (space, prefix) = (*key_space, bucket_id.to_bytes().to_vec());
        let state = DeleteBucketState::ScanKeyRows;
        self.page(state, space, prefix, (start, Self::SCAN_LIMIT))
    }

    fn key_rows_scanned(&mut self, values: Vec<(Key, Value)>, next: Option<Key>) -> Turn {
        let key_space = self.key_spaces.last().copied();
        let key_space = key_space.ok_or(DeleteBucketError::DeleteBucketFailed)?;
        for (key, value) in values {
            // A node-managed key also leaves its node vault row.
            if key_space == BUCKET_KEY_KEYSPACE {
                let record = BucketKeyRecord::from_bytes(value.as_ref())?;
                let entries = record.vault_entry.into_iter();
                let vault = entries.map(|id| VaultEntry::new(VaultPurpose::BucketKey, id));
                let vault =
                    vault.map(|entry| (NODE_VAULT_KEYSPACE.to_string(), entry.key().into()));
                self.key_deletes.extend(vault);
            }
            self.key_deletes.push((key_space.to_string(), key));
        }
        if next.is_none() {
            self.key_spaces.pop();
        }
        self.scan_key_rows(next)
    }

    fn scan_links(&mut self, start: Option<Key>) -> Turn {
        let group_id = self.group_id.ok_or(DeleteBucketError::DeleteBucketFailed)?;
        let prefix = group_id.to_bytes().to_vec();
        let state = DeleteBucketState::ScanLinks;
        self.page(
            state,
            BACKEND_IMPORT_KEYSPACE,
            prefix,
            (start, Self::SCAN_LIMIT),
        )
    }

    fn links_scanned(&mut self, values: Vec<(Key, Value)>, next: Option<Key>) -> Turn {
        for (_, value) in values {
            let rule = BackendImport::from_bytes(&value)?;
            if rule.bucket == self.bucket && rule.mapped_bucket().is_some() {
                self.links.push(rule);
            }
        }
        if next.is_some() {
            return self.scan_links(next);
        }
        if self.links.is_empty() {
            return self.delete_bucket_records();
        }
        let mut backends: Vec<_> = self.links.iter().map(|rule| rule.backend_id).collect();
        backends.sort_unstable();
        backends.dedup();
        let reads = backends.into_iter().map(|backend_id| {
            let key = aruna_ops_identity::groups::backends::backend_key(backend_id);
            (STORAGE_BACKEND_KEYSPACE.to_string(), key)
        });
        self.call(
            DeleteBucketState::ReadStorages,
            IoCall::Read(reads.collect()),
        )
    }

    /// Drops the links with a removal mark for their rows. A provider bucket that Aruna created
    /// on a `delete_empty` storage turns `deleting`, and its mark deletes it once it is empty.
    fn storages_read(&mut self, values: Vec<Option<Value>>) -> Turn {
        let mut writes: Vec<(String, Key, Value)> = Vec::new();
        let mut providers = Vec::new();
        for value in values.into_iter().flatten() {
            let mut record = GroupStorage::from_bytes(&value)?;
            let links = self
                .links
                .iter()
                .filter(|rule| rule.backend_id == record.backend_id);
            let buckets: Vec<String> = links
                .filter_map(|rule| rule.mapped_bucket())
                .filter(|bucket| record.deletes_empty(bucket))
                .map(str::to_string)
                .collect();
            if buckets.is_empty() {
                continue;
            }
            for bucket in buckets {
                let state = format!("{BUCKET_STATE}{bucket}");
                record
                    .public_config
                    .insert(state, BUCKET_DELETING.to_string());
                providers.push(ProviderCleanup {
                    backend_id: record.backend_id,
                    bucket,
                });
            }
            writes.extend(aruna_ops_identity::groups::backends::record_writes(
                &record,
            )?);
        }
        for rule in &self.links {
            let mark: Key = rule.import_id.to_bytes().to_vec().into();
            let cleanup = providers.iter().find(|cleanup| {
                cleanup.backend_id == rule.backend_id
                    && rule.mapped_bucket() == Some(cleanup.bucket.as_str())
            });
            let removal = RemovalMark {
                bucket: rule.bucket.clone(),
                cleanup: cleanup.cloned(),
            };
            let value = removal.to_bytes()?;
            writes.push((IMPORT_REMOVAL_KEYSPACE.to_string(), mark, value.into()));
            self.key_deletes
                .push((BACKEND_IMPORT_KEYSPACE.to_string(), rule.key()));
            self.key_deletes
                .push((IMPORT_DISCOVERY_KEYSPACE.to_string(), rule.key()));
        }
        self.call(DeleteBucketState::WriteLinks, IoCall::Write(writes))
    }

    fn delete_bucket_records(&mut self) -> Turn {
        self.scan_table_rows(0, None)
    }

    fn scan_table_rows(&mut self, space: usize, after: Option<Key>) -> Turn {
        let Some(name) = TABLE_ROW_SPACES.get(space) else {
            return self.write_bucket_deletes();
        };
        let state = DeleteBucketState::ScanTableRows(space);
        self.page(
            state,
            name,
            bucket_prefix(&self.bucket),
            (after, TABLE_PAGE),
        )
    }

    fn table_rows_read(&mut self, space: usize, (rows, next): PageRows) -> Turn {
        let name = TABLE_ROW_SPACES.get(space).copied();
        let name = name.ok_or(DeleteBucketError::DeleteBucketFailed)?;
        let rows = rows.into_iter().map(|(key, _)| (name.to_string(), key));
        self.table_deletes.extend(rows);
        match next {
            Some(after) => self.scan_table_rows(space, Some(after)),
            None => self.scan_table_rows(space + 1, None),
        }
    }

    fn write_bucket_deletes(&mut self) -> Turn {
        let bucket = self.bucket.as_bytes().to_vec();
        let mut deletes = vec![
            (S3_BUCKET_KEYSPACE.to_string(), bucket.clone().into()),
            // A bucket created again under this name starts without encryption.
            (
                BUCKET_ENCRYPTION_KEYSPACE.to_string(),
                bucket.clone().into(),
            ),
            (RENAME_MOVE_KEYSPACE.to_string(), bucket.clone().into()),
            (RENAME_TOTAL_KEYSPACE.to_string(), bucket.clone().into()),
            (MIGRATION_AHEAD_KEYSPACE.to_string(), bucket.clone().into()),
            (LINKED_JOB_KEYSPACE.to_string(), bucket.clone().into()),
            // A bucket created again under this name starts without its predecessor's count.
            (COVERAGE_COUNT_KEYSPACE.to_string(), bucket.clone().into()),
            (COUNT_QUEUE_KEYSPACE.to_string(), bucket.clone().into()),
            // A bucket created again under this name is no table bucket unless created as one.
            (TABLE_BUCKET_KEYSPACE.to_string(), bucket.clone().into()),
            (BUCKET_CREATION_KEYSPACE.to_string(), bucket.into()),
            (
                USAGE_STATS_KEYSPACE.to_string(),
                usage_bucket_key(&self.bucket).into(),
            ),
        ];
        if let Some(group_id) = self.group_id {
            let key = crate::s3::bucket::key::rows::group_bucket_key(group_id, &self.bucket);
            deletes.push((GROUP_ENCRYPTED_KEYSPACE.to_string(), key));
            let index = group_key(group_id, &self.bucket).into();
            deletes.push((TABLE_GROUP_KEYSPACE.to_string(), index));
        }
        if let Some(bucket_id) = self.bucket_id {
            let id: Key = bucket_id.to_bytes().to_vec().into();
            deletes.push((ABE_DUE_KEYSPACE.to_string(), id.clone()));
            deletes.push((ABE_REISSUE_KEYSPACE.to_string(), id.clone()));
            deletes.push((ABE_REKEY_KEYSPACE.to_string(), id));
        }
        deletes.append(&mut self.relationship_deletes);
        deletes.append(&mut self.key_deletes);
        deletes.append(&mut self.table_deletes);
        self.call(DeleteBucketState::DeleteBucket, IoCall::Delete(deletes))
    }

    fn handle_bucket_deleted(&mut self) -> Turn {
        let group_id = self.group_id.ok_or(DeleteBucketError::DeleteBucketFailed)?;
        let delta = UsageDelta {
            buckets: -1,
            ..Default::default()
        };
        let mut update = UsageCounterUpdate::for_group(group_id, delta);
        let call = update.start_calls(self.ids.mint(self.now_ms)).into_call();
        self.usage_update = Some(update);
        self.call(DeleteBucketState::UpdateUsage, call)
    }

    fn handle_usage_update(&mut self, result: IoResult) -> Turn {
        let update = self.usage_update.as_mut();
        let update = update.ok_or(DeleteBucketError::DeleteBucketFailed)?;
        match update.step_calls(result)? {
            Some(call) => Ok(Next::Call(call.into_call())),
            None => self.queue_trail(),
        }
    }

    /// A bucket created again under the name must not meet this one's deletes; the cleanup
    /// queue drops them, a page at a time, and only those made until now.
    fn queue_trail(&mut self) -> Turn {
        let group_id = self.group_id.ok_or(DeleteBucketError::DeleteBucketFailed)?;
        let work = BlobCleanupWork::DropTrail {
            group_id,
            bucket: Some(self.bucket.clone()),
            incarnation: self.incarnation,
        };
        let row = (
            BLOB_CLEANUP_KEYSPACE.to_string(),
            self.ids.mint(self.now_ms).to_bytes().to_vec().into(),
            work.to_bytes()?.into(),
        );
        self.call(DeleteBucketState::QueueTrail, IoCall::Write(vec![row]))
    }

    fn read_members(&mut self) -> Turn {
        let Some(group_id) = self.group_id.filter(|_| self.notices.is_some()) else {
            return self.deleted();
        };
        let read = read_row(AUTH_KEYSPACE, group_id.to_bytes().to_vec());
        self.call(DeleteBucketState::ReadMembers, read)
    }

    fn queue_notices(&mut self, value: Option<Value>) -> Turn {
        let (Some((node_id, realm_id)), Some(group_id)) = (self.notices, self.group_id) else {
            return self.deleted();
        };
        let document = value
            .map(|value| GroupAuthorizationDocument::from_bytes(&value))
            .transpose()?;
        let members = document.map(|document| group_members(&document, realm_id));
        let mut writes = Vec::new();
        for member in members.unwrap_or_default() {
            let kind = NotificationKind::BucketDeleted {
                bucket: self.bucket.clone(),
                node_id,
                group_id,
            };
            let outbox_id = self.ids.mint(self.now_ms);
            let record = NotificationRecord::new(
                self.ids.mint(self.now_ms),
                member,
                NotificationClass::Direct,
                kind,
                outbox_id.timestamp_ms(),
            );
            writes.push(outbox_write_entry(&NotificationOutboxRecord {
                outbox_id,
                record,
            })?);
        }
        if writes.is_empty() {
            return self.deleted();
        }
        self.notified = true;
        self.call(DeleteBucketState::QueueNotices, IoCall::Write(writes))
    }

    /// The wakes that follow the commit.
    fn deleted(&mut self) -> Turn {
        let mut calls: Vec<IoCall> = vec![schedule_snapshot_publish().into()];
        if self.notified {
            calls.push(schedule_drain_effect().into());
        }
        // The registry frees the slots of the deleted bucket id; nothing can read it any more.
        if let Some(bucket_id) = self.bucket_id {
            let lock = BlobEffect::LockKey {
                bucket_id,
                session: None,
            };
            calls.push(Effect::blob(lock).into());
        }
        let wake = |key| {
            let after = std::time::Duration::ZERO;
            IoCall::from(Effect::Task(TaskEffect::ShortenTimer { key, after }))
        };
        if !self.relationships.is_empty() {
            calls.push(wake(TaskKey::DrainMirrorRepair));
        }
        // The import schedule purges the object rows of the removed links.
        if !self.links.is_empty() {
            calls.push(wake(TaskKey::RunBackendImports));
        }
        Ok(Next::Then { output: (), calls })
    }
}

impl Operation for DeleteBucketOperation {
    type Output = ();
    type Error = DeleteBucketError;

    fn first(&mut self) -> Turn {
        let key: Key = self.bucket.as_bytes().into();
        let reads = vec![
            (S3_BUCKET_KEYSPACE.to_string(), key.clone()),
            (BUCKET_CREATION_KEYSPACE.to_string(), key),
        ];
        self.call(DeleteBucketState::ReadBucket, IoCall::Read(reads))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match self.state {
            DeleteBucketState::ReadBucket => self.handle_bucket_read(result.values()?),
            DeleteBucketState::CheckCurrentObjects => self.objects_checked(result.page()?.0),
            DeleteBucketState::CheckVersions => self.handle_versions_checked(result.page()?.0),
            DeleteBucketState::CheckMultipartUploads => self.uploads_checked(result.page()?.0),
            DeleteBucketState::ScanOutRelationships | DeleteBucketState::ScanInRelationships => {
                let (rows, next) = result.page()?;
                self.handle_relationship_scan(rows, next)
            }
            DeleteBucketState::WriteRepairs => {
                result.done()?;
                self.read_encryption()
            }
            DeleteBucketState::ReadEncryption => self.encryption_read(result.value()?),
            DeleteBucketState::ScanKeyRows => {
                let (rows, next) = result.page()?;
                self.key_rows_scanned(rows, next)
            }
            DeleteBucketState::ScanLinks => {
                let (rows, next) = result.page()?;
                self.links_scanned(rows, next)
            }
            DeleteBucketState::ReadStorages => self.storages_read(result.values()?),
            DeleteBucketState::WriteLinks => {
                result.done()?;
                self.delete_bucket_records()
            }
            DeleteBucketState::ScanTableRows(space) => self.table_rows_read(space, result.page()?),
            DeleteBucketState::DeleteBucket => {
                result.done()?;
                self.handle_bucket_deleted()
            }
            DeleteBucketState::UpdateUsage => self.handle_usage_update(result),
            DeleteBucketState::QueueTrail => {
                result.done()?;
                self.read_members()
            }
            DeleteBucketState::ReadMembers => self.queue_notices(result.value()?),
            DeleteBucketState::QueueNotices => {
                result.done()?;
                self.deleted()
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

/// The group's members of the serving realm; users of other realms have no inbox here.
fn group_members(document: &GroupAuthorizationDocument, realm_id: RealmId) -> Vec<UserId> {
    let mut members: Vec<UserId> = document
        .roles
        .values()
        .flat_map(|role| role.assigned_users.iter().copied())
        .filter(|user| !user.is_nil() && user.realm_id == realm_id)
        .collect();
    members.sort();
    members.dedup();
    members
}

#[cfg(test)]
mod link_tests {
    use super::*;
    use aruna_core::structs::storage::backend_import::PLAIN_PATTERN;
    use aruna_core::structs::storage::cleanup::CleanupStrategy;
    use aruna_core::structs::storage::format::Compression;
    use aruna_core::structs::storage::group_backend::GroupBackendKind;
    use aruna_core::user::id::UserId;
    use std::time::SystemTime;
    use ulid::Ulid;

    const GROUP: Ulid = Ulid::from_parts(1, 1);
    const BACKEND: Ulid = Ulid::from_parts(2, 2);

    fn bucket() -> Value {
        let info = BucketInfo {
            group_id: GROUP,
            created_at: SystemTime::UNIX_EPOCH,
            created_by: UserId::default(),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Compression::Off,
            distribution: None,
        };
        info.to_bytes().unwrap().into()
    }

    fn rule() -> BackendImport {
        BackendImport {
            import_id: Ulid::from_parts(3, 3),
            group_id: GROUP,
            backend_id: BACKEND,
            backend_prefix: "team-a-x/".to_string(),
            bucket: "x".to_string(),
            key_prefix: String::new(),
            schedule: None,
            created_by: UserId::default(),
            created_at: SystemTime::UNIX_EPOCH,
            updated_at: SystemTime::UNIX_EPOCH,
            last_job: None,
            last_started_ms: None,
            write_backend_id: None,
            write_prefix: None,
            write_pattern: PLAIN_PATTERN.to_string(),
        }
    }

    fn storage(mode: &str) -> Value {
        let public = [
            ("endpoint", "https://s3.example.test"),
            ("bucket_prefix", "team-a-"),
            ("bucket_delete", mode),
            ("bucket:team-a-x", "created"),
        ];
        let record = GroupStorage {
            backend_id: BACKEND,
            group_id: GROUP,
            name: "tenant".to_string(),
            kind: GroupBackendKind::S3,
            public_config: public
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
            created_at: SystemTime::UNIX_EPOCH,
            updated_at: SystemTime::UNIX_EPOCH,
            created_by: UserId::default(),
            disabled: false,
            cleanup: CleanupStrategy::Retain,
        };
        record.to_bytes().unwrap().into()
    }

    fn empty() -> IoResult {
        IoResult::Page {
            rows: Vec::new(),
            next: None,
        }
    }

    fn call(turn: Turn) -> IoCall {
        match turn {
            Ok(Next::Call(call)) => call,
            other => panic!("expected a call, got {other:?}"),
        }
    }

    /// Whether `calls` wake the task `key`.
    fn wakes(calls: &[IoCall], key: TaskKey) -> bool {
        calls.iter().any(|call| {
            matches!(call, IoCall::Effect(effect)
                if matches!(&**effect, Effect::Task(TaskEffect::ShortenTimer { key: woken, .. })
                    if *woken == key))
        })
    }

    /// Deletes bucket `x` linked to `team-a-x`; answers the link writes, the deletes and the
    /// calls after the commit.
    type Deleted = (Vec<(String, Key, Value)>, Vec<(String, Key)>, Vec<IoCall>);

    fn delete(mode: &str) -> Deleted {
        let mut operation = DeleteBucketOperation::new("x".to_string());
        operation.first().unwrap();
        let read = IoResult::Values(vec![Some(bucket()), None]);
        operation.next(read).unwrap();
        for _ in 0..5 {
            operation.next(empty()).unwrap();
        }
        operation.next(IoResult::Values(vec![None])).unwrap();
        let link = (rule().key(), rule().to_bytes().unwrap().into());
        let rows = vec![link];
        operation.next(IoResult::Page { rows, next: None }).unwrap();
        let read = IoResult::Values(vec![Some(storage(mode))]);
        let IoCall::Write(writes) = call(operation.next(read)) else {
            panic!("expected the link writes");
        };
        // The markers and retirement rows of a table bucket are paged first; none here.
        operation.next(IoResult::Done).unwrap();
        operation.next(empty()).unwrap();
        let IoCall::Delete(deletes) = call(operation.next(empty())) else {
            panic!("expected the deletes");
        };
        operation.next(IoResult::Done).unwrap();
        operation.next(IoResult::Done).unwrap();
        // The bucket's delete trail is queued for removal with the delete.
        let IoCall::Write(trail) = call(operation.next(IoResult::Done)) else {
            panic!("expected the trail drop");
        };
        let [(key_space, _, value)] = trail.as_slice() else {
            panic!("expected one trail row, got {trail:?}");
        };
        assert_eq!(key_space, BLOB_CLEANUP_KEYSPACE);
        let work = BlobCleanupWork::from_bytes(value).unwrap();
        assert!(matches!(work, BlobCleanupWork::DropTrail { bucket: Some(ref b), .. } if b == "x"));
        let Ok(Next::Then { calls, .. }) = operation.next(IoResult::Done) else {
            panic!("expected the end of the delete");
        };
        (writes, deletes, calls)
    }

    // The coverage count and its queue entry go with the bucket, so a bucket created again under
    // the name never reports its predecessor's totals.
    #[test]
    fn drops_coverage_count() {
        let (_, deletes, _) = delete("keep");
        for space in [COVERAGE_COUNT_KEYSPACE, COUNT_QUEUE_KEYSPACE] {
            let dropped =
                (deletes.iter()).any(|(key_space, key)| key_space == space && &key[..] == b"x");
            assert!(dropped, "{space} keeps the deleted bucket's row");
        }
    }

    /// Members of the serving realm each get one bucket deletion record, drained after commit.
    #[test]
    fn queues_member_purges() {
        let realm = RealmId([1; 32]);
        let node_id = iroh::SecretKey::from_bytes(&[3; 32]).public();
        let (first, second) = (
            UserId::new(Ulid::from_parts(5, 1), realm),
            UserId::new(Ulid::from_parts(5, 2), realm),
        );
        let foreign = UserId::new(Ulid::from_parts(5, 3), RealmId([2; 32]));
        let mut document = GroupAuthorizationDocument::default_group_doc(first, realm, GROUP);
        for role in document.roles.values_mut() {
            role.assigned_users.extend([first, second, foreign]);
        }
        let actor = aruna_core::structs::identity::auth::Actor {
            node_id,
            user_id: first,
            realm_id: realm,
        };
        let mut operation =
            DeleteBucketOperation::new("x".to_string()).purge_notices(Some((node_id, realm)));
        operation.group_id = Some(GROUP);
        operation.state = DeleteBucketState::QueueTrail;

        let IoCall::Read(reads) = call(operation.next(IoResult::Done)) else {
            panic!("expected the group read");
        };
        let [(key_space, key)] = reads.as_slice() else {
            panic!("expected one read, got {reads:?}");
        };
        assert_eq!(
            (key_space.as_str(), key.as_ref()),
            (AUTH_KEYSPACE, &GROUP.to_bytes()[..])
        );
        let document = Some(document.to_bytes(&actor).unwrap().into());
        let IoCall::Write(writes) = call(operation.next(IoResult::Values(vec![document]))) else {
            panic!("expected the outbox rows");
        };
        let mut recipients: Vec<UserId> = writes
            .iter()
            .map(|(_, _, value)| {
                let row = NotificationOutboxRecord::from_bytes(value).unwrap();
                let expected = NotificationKind::BucketDeleted {
                    bucket: "x".to_string(),
                    node_id,
                    group_id: GROUP,
                };
                assert_eq!(row.record.kind, expected);
                row.record.recipient
            })
            .collect();
        recipients.sort();
        assert_eq!(recipients, vec![first, second]);
        let Ok(Next::Then { calls, .. }) = operation.next(IoResult::Done) else {
            panic!("expected the end of the delete");
        };
        let drain = IoCall::from(schedule_drain_effect());
        assert!(calls.contains(&drain), "{calls:?}");
    }

    /// The provider bucket the link's removal mark still has to delete.
    fn mark_cleanup(writes: &[(String, Key, Value)]) -> Option<ProviderCleanup> {
        let (_, _, value) = writes
            .iter()
            .find(|(space, ..)| space == IMPORT_REMOVAL_KEYSPACE)
            .unwrap();
        RemovalMark::from_bytes(value).unwrap().cleanup
    }

    #[test]
    fn deletes_empty_provider() {
        let (writes, deletes, calls) = delete("delete_empty");
        assert!(deletes.contains(&(BACKEND_IMPORT_KEYSPACE.to_string(), rule().key())));
        assert!(deletes.contains(&(IMPORT_DISCOVERY_KEYSPACE.to_string(), rule().key())));
        let marker = (RENAME_MOVE_KEYSPACE.to_string(), b"x".to_vec().into());
        assert!(deletes.contains(&marker));
        let total = (RENAME_TOTAL_KEYSPACE.to_string(), b"x".to_vec().into());
        assert!(deletes.contains(&total));
        let job = (LINKED_JOB_KEYSPACE.to_string(), b"x".to_vec().into());
        assert!(deletes.contains(&job));
        let record = writes
            .iter()
            .find(|(space, ..)| space == STORAGE_BACKEND_KEYSPACE)
            .map(|(_, _, value)| GroupStorage::from_bytes(value).unwrap())
            .unwrap();
        // The state fences new links until the mark deleted the bucket.
        assert_eq!(record.bucket_state("team-a-x"), Some(BUCKET_DELETING));
        let cleanup = ProviderCleanup {
            backend_id: BACKEND,
            bucket: "team-a-x".to_string(),
        };
        assert_eq!(mark_cleanup(&writes), Some(cleanup));
        assert!(wakes(&calls, TaskKey::RunBackendImports));
    }

    #[test]
    fn keeps_provider_bucket() {
        let (writes, deletes, _) = delete("keep");
        // The link goes either way; the provider bucket and its record stay.
        assert!(deletes.contains(&(BACKEND_IMPORT_KEYSPACE.to_string(), rule().key())));
        let rows = writes.iter();
        assert!(
            !rows
                .clone()
                .any(|(space, ..)| space == STORAGE_BACKEND_KEYSPACE)
        );
        assert_eq!(mark_cleanup(&writes), None);
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::s3::bucket::create::CreateBucketOperation;
    use aruna_core::effects::StorageEffect;
    use aruna_core::events::{Event, StorageEvent};
    use aruna_core::keyspaces::{
        BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE, MIRROR_REPAIR_KEYSPACE,
        RELATIONSHIP_IN_KEYSPACE, RELATIONSHIP_OUT_KEYSPACE,
    };
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::storage::blob::{BlobVersion, CurrentVersionPointer};
    use aruna_core::structs::storage::format::Compression;
    use aruna_core::structs::storage::replication::ArunaArn;
    use aruna_core::structs::storage::usage::BucketCounters;
    use aruna_core::structs::sync_relationship::{
        SyncMode, SyncState, SyncStatusSnapshot, sync_relationship_key,
    };
    use aruna_runner::driver::{DriverContext, drive};
    use aruna_storage::storage;
    use std::time::SystemTime;
    use ulid::Ulid;

    #[tokio::test]
    async fn test_delete_bucket() {
        let storage_handle = storage::memory::MemoryStorage::open();
        let driver_ctx = DriverContext {
            storage_handle: storage_handle.clone(),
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

        let bucket = "bucket-a".to_string();
        drive(
            CreateBucketOperation::new(
                bucket.clone(),
                BucketInfo {
                    group_id: Ulid::generate(),
                    created_at: SystemTime::now(),
                    created_by: Default::default(),
                    cors_configuration: None,
                    storage_routing: Vec::new(),
                    placement_policies: Vec::new(),
                    placement_policy_generation: 0,
                    compression: Compression::Off,
                    distribution: None,
                },
            ),
            &driver_ctx,
        )
        .await
        .unwrap();
        let counter = || {
            storage_handle.send_storage_effect(StorageEffect::Read {
                key_space: USAGE_STATS_KEYSPACE.to_string(),
                key: usage_bucket_key(&bucket).into(),
                txn_id: None,
            })
        };
        // A new bucket starts with an empty counter row, and its delete removes the row.
        let Event::Storage(StorageEvent::ReadResult { value, .. }) = counter().await else {
            panic!("missing read result");
        };
        let row = BucketCounters::from_bytes(&value.expect("the bucket counter row")).unwrap();
        assert_eq!(row, BucketCounters::default());

        drive(DeleteBucketOperation::new(bucket.clone()), &driver_ctx)
            .await
            .unwrap();

        let Event::Storage(StorageEvent::ReadResult { value, .. }) = counter().await else {
            panic!("missing read result");
        };
        assert!(value.is_none());
        let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage_handle
            .send_storage_effect(StorageEffect::Read {
                key_space: S3_BUCKET_KEYSPACE.to_string(),
                key: bucket.clone().into(),
                txn_id: None,
            })
            .await
        else {
            panic!("missing read result");
        };
        assert!(value.is_none());
        // A bucket created again under the name gets its own creation id.
        let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage_handle
            .send_storage_effect(StorageEffect::Read {
                key_space: BUCKET_CREATION_KEYSPACE.to_string(),
                key: bucket.into(),
                txn_id: None,
            })
            .await
        else {
            panic!("missing read result");
        };
        assert!(value.is_none());
    }

    #[test]
    fn member_checks_inventory() {
        // A member bucket looks for open uploads in its set's inventory, not every upload here.
        let binding = DistributionBinding {
            set_id: Ulid::from_bytes([3; 16]),
            member_id: Ulid::from_bytes([4; 16]),
            incarnation: 5,
            revision: Default::default(),
        };
        let info = BucketInfo {
            group_id: Ulid::from_bytes([6; 16]),
            created_at: SystemTime::UNIX_EPOCH,
            created_by: Default::default(),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Compression::Off,
            distribution: Some(binding.clone()),
        };
        let mut operation = DeleteBucketOperation::new("spire".to_string()).bound_to(binding);
        operation.first().unwrap();
        let read = IoResult::Values(vec![Some(info.to_bytes().unwrap().into()), None]);
        operation.next(read).unwrap();
        let empty = || IoResult::Page {
            rows: Vec::new(),
            next: None,
        };
        operation.next(empty()).unwrap();
        let turn = operation.next(empty());
        assert!(matches!(
            turn,
            Ok(Next::Call(IoCall::Page { space, limit: 1, .. }))
                if space == UPLOAD_INVENTORY_KEYSPACE
        ));
        let rows = vec![(vec![3; 20].into(), Vec::new().into())];
        let turn = operation.next(IoResult::Page { rows, next: None });
        assert_eq!(turn.err(), Some(DeleteBucketError::NotEmpty));
    }

    #[tokio::test]
    async fn removes_encryption_settings() {
        use aruna_core::structs::storage::encryption::{BucketKeyRef, EncryptionMode};
        let storage_handle = storage::memory::MemoryStorage::open();
        let driver_ctx = DriverContext {
            storage_handle: storage_handle.clone(),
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
        let bucket = "bucket-a".to_string();
        let info = BucketInfo {
            group_id: Ulid::generate(),
            created_at: SystemTime::now(),
            created_by: Default::default(),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Compression::Off,
            distribution: None,
        };
        drive(
            CreateBucketOperation::new(bucket.clone(), info),
            &driver_ctx,
        )
        .await
        .unwrap();
        let (bucket_id, other_id, vault_id) =
            (Ulid::generate(), Ulid::generate(), Ulid::generate());
        let settings = BucketEncryption {
            mode: EncryptionMode::NodeManaged,
            bucket_id: Some(bucket_id),
            key_generation: 1,
            ..Default::default()
        };
        let mut record =
            BucketKeyRecord::new(BucketKeyRef::new(bucket_id, 1), vault_id, [5; 32], 1);
        record.vault_entry = Some(vault_id);
        let other = BucketKeyRecord::new(BucketKeyRef::new(other_id, 1), vault_id, [5; 32], 1);
        let vault_key = VaultEntry::new(VaultPurpose::BucketKey, vault_id).key();
        let suffixed = |id: Ulid| [&id.to_bytes()[..], b"row"].concat();
        let rows = [
            (
                BUCKET_ENCRYPTION_KEYSPACE,
                bucket.as_bytes().to_vec(),
                settings.to_bytes().unwrap(),
            ),
            (
                BUCKET_KEY_KEYSPACE,
                record.key.key(),
                record.to_bytes().unwrap(),
            ),
            (
                BUCKET_KEY_KEYSPACE,
                other.key.key(),
                other.to_bytes().unwrap(),
            ),
            (BUCKET_HOLDER_KEYSPACE, suffixed(bucket_id), vec![1]),
            (KEY_COPY_KEYSPACE, suffixed(bucket_id), vec![1]),
            (NODE_VAULT_KEYSPACE, vault_key.clone(), vec![1]),
            (ABE_DUE_KEYSPACE, bucket_id.to_bytes().to_vec(), vec![1]),
            (ABE_REISSUE_KEYSPACE, bucket_id.to_bytes().to_vec(), vec![1]),
            (ABE_REKEY_KEYSPACE, bucket_id.to_bytes().to_vec(), vec![1]),
        ];
        for (key_space, key, value) in rows.clone() {
            storage_handle
                .send_storage_effect(StorageEffect::Write {
                    key_space: key_space.to_string(),
                    key: key.into(),
                    value: value.into(),
                    txn_id: None,
                })
                .await;
        }

        drive(DeleteBucketOperation::new(bucket.clone()), &driver_ctx)
            .await
            .unwrap();

        // Every row of the bucket goes; the keys of another bucket stay.
        for (index, (key_space, key, _)) in rows.into_iter().enumerate() {
            let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage_handle
                .send_storage_effect(StorageEffect::Read {
                    key_space: key_space.to_string(),
                    key: key.into(),
                    txn_id: None,
                })
                .await
            else {
                panic!("missing read result");
            };
            assert_eq!(value.is_some(), index == 2, "row {index} of {key_space}");
        }
    }

    #[tokio::test]
    async fn removes_table_rows() {
        // A table bucket's namespace markers and retirement rows go with it; another bucket whose
        // name extends this one keeps its own.
        use aruna_core::structs::storage::table_bucket::{namespace_marker, retirement_key};
        let storage_handle = storage::memory::MemoryStorage::open();
        let driver_ctx = DriverContext::storage_only(storage_handle.clone());
        let info = BucketInfo {
            group_id: Ulid::generate(),
            created_at: SystemTime::now(),
            created_by: Default::default(),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Compression::Off,
            distribution: None,
        };
        let create = CreateBucketOperation::new("lake".to_string(), info.clone()).as_table();
        drive(create, &driver_ctx).await.unwrap();
        let index = aruna_core::structs::storage::table_bucket::group_key(info.group_id, "lake");
        let rows = [
            (TABLE_MARKER_KEYSPACE, namespace_marker("lake", "ns")),
            (
                TABLE_RETIREMENT_KEYSPACE,
                retirement_key(("lake", "ns", "t"), 1, [1; 16]),
            ),
            (TABLE_GROUP_KEYSPACE, index),
            (TABLE_MARKER_KEYSPACE, namespace_marker("lake2", "ns")),
            (
                TABLE_RETIREMENT_KEYSPACE,
                retirement_key(("lake2", "ns", "t"), 1, [1; 16]),
            ),
        ];
        for (key_space, key) in rows.clone() {
            storage_handle
                .send_storage_effect(StorageEffect::Write {
                    key_space: key_space.to_string(),
                    key: key.into(),
                    value: vec![1].into(),
                    txn_id: None,
                })
                .await;
        }

        drive(DeleteBucketOperation::new("lake".to_string()), &driver_ctx)
            .await
            .unwrap();

        for (index, (key_space, key)) in rows.into_iter().enumerate() {
            let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage_handle
                .send_storage_effect(StorageEffect::Read {
                    key_space: key_space.to_string(),
                    key: key.into(),
                    txn_id: None,
                })
                .await
            else {
                panic!("missing read result");
            };
            assert_eq!(value.is_some(), index >= 3, "row {index} of {key_space}");
        }
    }

    #[test]
    fn commit_locks_keys() {
        let mut operation = DeleteBucketOperation::new("bucket".to_string());
        let bucket_id = Ulid::generate();
        operation.bucket_id = Some(bucket_id);
        let Ok(Next::Then { calls, .. }) = operation.deleted() else {
            panic!("expected the end of the delete");
        };
        let lock = IoCall::from(Effect::blob(BlobEffect::LockKey {
            bucket_id,
            session: None,
        }));
        assert!(calls.contains(&lock), "{calls:?}");
    }

    #[tokio::test]
    async fn removes_replication_config() {
        let storage_handle = storage::memory::MemoryStorage::open();
        let driver_ctx = DriverContext {
            storage_handle: storage_handle.clone(),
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

        let bucket = "bucket-a".to_string();
        drive(
            CreateBucketOperation::new(
                bucket.clone(),
                BucketInfo {
                    group_id: Ulid::generate(),
                    created_at: SystemTime::now(),
                    created_by: aruna_core::user::id::UserId::nil(RealmId::from_bytes([0u8; 32])),
                    cors_configuration: None,
                    storage_routing: Vec::new(),
                    placement_policies: Vec::new(),
                    placement_policy_generation: 0,
                    compression: Compression::Off,
                    distribution: None,
                },
            ),
            &driver_ctx,
        )
        .await
        .unwrap();

        drive(DeleteBucketOperation::new(bucket.clone()), &driver_ctx)
            .await
            .unwrap();

        let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage_handle
            .send_storage_effect(StorageEffect::Read {
                key_space: S3_BUCKET_KEYSPACE.to_string(),
                key: bucket.clone().into(),
                txn_id: None,
            })
            .await
        else {
            panic!("missing bucket read result");
        };
        assert!(value.is_none());
    }

    #[tokio::test]
    async fn deletes_sync_records() {
        let storage_handle = storage::memory::MemoryStorage::open();
        let driver_ctx = DriverContext {
            storage_handle: storage_handle.clone(),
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
        let bucket = "ws-temporary".to_string();
        drive(
            CreateBucketOperation::new(
                bucket.clone(),
                BucketInfo {
                    group_id: Ulid::generate(),
                    created_at: SystemTime::now(),
                    created_by: Default::default(),
                    cors_configuration: None,
                    storage_routing: Vec::new(),
                    placement_policies: Vec::new(),
                    placement_policy_generation: 0,
                    compression: Compression::Off,
                    distribution: None,
                },
            ),
            &driver_ctx,
        )
        .await
        .unwrap();
        let realm_id = RealmId::from_bytes([7; 32]);
        let local_node = iroh::SecretKey::from_bytes(&[8; 32]).public();
        let remote_node = iroh::SecretKey::from_bytes(&[9; 32]).public();
        let creator = aruna_core::user::id::UserId::nil(realm_id);
        let relationships = [
            SyncRelationship {
                id: Ulid::from(1u128),
                source: ArunaArn::s3_bucket(realm_id, local_node, &bucket).unwrap(),
                target: ArunaArn::s3_bucket(realm_id, remote_node, "target").unwrap(),
                mode: SyncMode::Continuous,
                reference_handling: Default::default(),
                reference_serving: false,
                replicate_deletes: true,
                created_by: creator,
                created_at: SystemTime::UNIX_EPOCH,
                state: SyncState::Enabled,
                status: SyncStatusSnapshot::default(),
            },
            SyncRelationship {
                id: Ulid::from(2u128),
                source: ArunaArn::s3_bucket(realm_id, remote_node, "source").unwrap(),
                target: ArunaArn::s3_bucket(realm_id, local_node, &bucket).unwrap(),
                mode: SyncMode::Continuous,
                reference_handling: Default::default(),
                reference_serving: false,
                replicate_deletes: true,
                created_by: creator,
                created_at: SystemTime::UNIX_EPOCH,
                state: SyncState::Enabled,
                status: SyncStatusSnapshot::default(),
            },
        ];
        let keys = [
            (
                RELATIONSHIP_OUT_KEYSPACE,
                sync_relationship_key(&bucket, relationships[0].id),
                relationships[0].to_bytes().unwrap(),
            ),
            (
                RELATIONSHIP_IN_KEYSPACE,
                sync_relationship_key(&bucket, relationships[1].id),
                relationships[1].to_bytes().unwrap(),
            ),
        ];
        for (key_space, key, value) in &keys {
            storage_handle
                .send_storage_effect(StorageEffect::Write {
                    key_space: (*key_space).to_string(),
                    key: key.clone().into(),
                    value: value.clone().into(),
                    txn_id: None,
                })
                .await;
        }

        drive(DeleteBucketOperation::new(bucket), &driver_ctx)
            .await
            .unwrap();

        for (key_space, key, _) in keys {
            let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage_handle
                .send_storage_effect(StorageEffect::Read {
                    key_space: key_space.to_string(),
                    key: key.into(),
                    txn_id: None,
                })
                .await
            else {
                panic!("missing sync relationship read result");
            };
            assert!(value.is_none());
        }
        for relationship in relationships {
            let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage_handle
                .send_storage_effect(StorageEffect::Read {
                    key_space: MIRROR_REPAIR_KEYSPACE.to_string(),
                    key: relationship.id.to_bytes().to_vec().into(),
                    txn_id: None,
                })
                .await
            else {
                panic!("missing sync mirror repair read result");
            };
            assert!(value.is_some());
        }
    }

    #[tokio::test]
    async fn nonempty_bucket_rejected() {
        let storage_handle = storage::memory::MemoryStorage::open();
        let driver_ctx = DriverContext {
            storage_handle: storage_handle.clone(),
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

        let bucket = "bucket-a".to_string();
        let _ = storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: S3_BUCKET_KEYSPACE.to_string(),
                key: bucket.clone().into(),
                value: BucketInfo {
                    group_id: Ulid::generate(),
                    created_at: SystemTime::now(),
                    created_by: Default::default(),
                    cors_configuration: None,
                    storage_routing: Vec::new(),
                    placement_policies: Vec::new(),
                    placement_policy_generation: 0,
                    compression: Compression::Off,
                    distribution: None,
                }
                .to_bytes()
                .unwrap()
                .into(),
                txn_id: None,
            })
            .await;

        let version_id = Ulid::generate();
        let _ = storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: BLOB_HEAD_KEYSPACE.to_string(),
                key: BlobHeadKey::new(&bucket, "key").to_bytes().unwrap().into(),
                value: CurrentVersionPointer::new(version_id)
                    .to_bytes()
                    .unwrap()
                    .into(),
                txn_id: None,
            })
            .await;
        let _ = storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: BLOB_VERSIONS_KEYSPACE.to_string(),
                key: VersionKey::new(&bucket, "key", version_id)
                    .to_bytes()
                    .unwrap()
                    .into(),
                value: BlobVersion::deleted(SystemTime::now(), Default::default())
                    .to_bytes()
                    .unwrap()
                    .into(),
                txn_id: None,
            })
            .await;

        let result = drive(DeleteBucketOperation::new(bucket), &driver_ctx).await;
        assert_eq!(result.unwrap_err(), DeleteBucketError::NotEmpty);
    }

    #[tokio::test]
    async fn versioned_bucket_rejected() {
        let storage_handle = storage::memory::MemoryStorage::open();
        let driver_ctx = DriverContext {
            storage_handle: storage_handle.clone(),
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

        let bucket = "bucket-a".to_string();
        let _ = storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: S3_BUCKET_KEYSPACE.to_string(),
                key: bucket.clone().into(),
                value: BucketInfo {
                    group_id: Ulid::generate(),
                    created_at: SystemTime::now(),
                    created_by: Default::default(),
                    cors_configuration: None,
                    storage_routing: Vec::new(),
                    placement_policies: Vec::new(),
                    placement_policy_generation: 0,
                    compression: Compression::Off,
                    distribution: None,
                }
                .to_bytes()
                .unwrap()
                .into(),
                txn_id: None,
            })
            .await;
        let _ = storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: BLOB_VERSIONS_KEYSPACE.to_string(),
                key: VersionKey::new(&bucket, "deleted-key", Ulid::generate())
                    .to_bytes()
                    .unwrap()
                    .into(),
                value: BlobVersion::deleted(SystemTime::now(), Default::default())
                    .to_bytes()
                    .unwrap()
                    .into(),
                txn_id: None,
            })
            .await;

        let result = drive(DeleteBucketOperation::new(bucket), &driver_ctx).await;
        assert_eq!(result.unwrap_err(), DeleteBucketError::NotEmpty);
    }
}
