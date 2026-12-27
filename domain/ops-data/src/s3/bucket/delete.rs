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
    BUCKET_KEY_KEYSPACE, BUCKET_OVERFLOW_KEYSPACE, CHECK_QUEUE_KEYSPACE,
    COMPRESSION_MIGRATION_KEYSPACE, COMPRESSION_QUEUE_KEYSPACE, COUNT_QUEUE_KEYSPACE,
    COVERAGE_COUNT_KEYSPACE, GROUP_ENCRYPTED_KEYSPACE, IMPORT_COUNT_KEYSPACE,
    IMPORT_DISCOVERY_KEYSPACE, IMPORT_REMOVAL_KEYSPACE, KEY_COPY_KEYSPACE, LINKED_JOB_KEYSPACE,
    MIGRATION_AHEAD_KEYSPACE, NODE_VAULT_KEYSPACE, RELATIONSHIP_IN_KEYSPACE,
    RELATIONSHIP_OUT_KEYSPACE, RENAME_MOVE_KEYSPACE, RENAME_TOTAL_KEYSPACE, S3_BUCKET_KEYSPACE,
    STORAGE_BACKEND_KEYSPACE, STORAGE_CHECK_KEYSPACE, TABLE_BUCKET_KEYSPACE, TABLE_GROUP_KEYSPACE,
    TABLE_MARKER_KEYSPACE, TABLE_RETIREMENT_KEYSPACE, TRANSITION_KEYSPACE,
    TRANSITION_QUEUE_KEYSPACE, UPLOAD_INVENTORY_KEYSPACE, UPLOAD_KEYSPACE, USAGE_STATS_KEYSPACE,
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
use aruna_core::structs::storage::overflow::{count_key, overflow_key};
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
    relationship_deletes: Vec<(&'static str, Key)>,
    relationships: Vec<SyncRelationship>,
    /// Stable id of an encrypted bucket, whose key rows go with it.
    bucket_id: Option<ulid::Ulid>,
    key_spaces: Vec<&'static str>,
    key_deletes: Vec<(&'static str, Key)>,
    /// Namespace markers and retirement rows, so a bucket created again starts without them.
    table_deletes: Vec<(&'static str, Key)>,
    /// Rules that link this bucket whole to a provider bucket; they go with it.
    links: Vec<BackendImport>,
    /// The group's rules of other buckets, whose provider buckets stay.
    others: Vec<BackendImport>,
    /// A set deletion deletes only the member bucket of this binding.
    member: Option<DistributionBinding>,
    /// This node and its realm, set when the group members' notices about the bucket go too.
    notices: Option<(NodeId, RealmId)>,
    notified: bool,
}

impl Operation for DeleteBucketOperation {
    type Output = ();
    type Error = DeleteBucketError;

    fn first(&mut self) -> Turn {
        let key: Key = self.bucket.as_bytes().into();
        let reads = vec![
            (S3_BUCKET_KEYSPACE, key.clone()),
            (BUCKET_CREATION_KEYSPACE, key),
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
            others: Vec::new(),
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
        space: &'static str,
        prefix: impl Into<Key>,
        (after, limit): (Option<Key>, usize),
    ) -> Turn {
        let page = IoCall::Page {
            space,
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
            self.relationship_deletes.push((key_space, key));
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
                let vault = vault.map(|entry| (NODE_VAULT_KEYSPACE, entry.key().into()));
                self.key_deletes.extend(vault);
            }
            self.key_deletes.push((key_space, key));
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
            if rule.bucket != self.bucket {
                self.others.push(rule);
            } else if rule.mapped_bucket().is_some() {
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
            (STORAGE_BACKEND_KEYSPACE, key)
        });
        self.call(
            DeleteBucketState::ReadStorages,
            IoCall::Read(reads.collect()),
        )
    }

    /// Drops the links with a removal mark for their rows. A provider bucket that Aruna created
    /// on a `delete_empty` storage and no other rule uses turns `deleting`, and its mark deletes
    /// it once it is empty.
    fn storages_read(&mut self, values: Vec<Option<Value>>) -> Turn {
        let group_id = self.group_id.ok_or(DeleteBucketError::DeleteBucketFailed)?;
        let mut writes: Vec<(&'static str, Key, Value)> = Vec::new();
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
                .filter(|bucket| {
                    let mut others = self.others.iter();
                    !others.any(|rule| rule.uses_bucket(record.backend_id, bucket))
                })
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
            writes.push((IMPORT_REMOVAL_KEYSPACE, mark, value.into()));
            self.key_deletes.push((BACKEND_IMPORT_KEYSPACE, rule.key()));
            self.key_deletes
                .push((IMPORT_DISCOVERY_KEYSPACE, rule.key()));
            let count = count_key(rule.import_id);
            self.key_deletes.push((IMPORT_COUNT_KEYSPACE, count));
        }
        // A bucket created again under this name starts without limits.
        let limits = overflow_key(group_id, &self.bucket);
        self.key_deletes.push((BUCKET_OVERFLOW_KEYSPACE, limits));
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
        let rows = rows.into_iter().map(|(key, _)| (name, key));
        self.table_deletes.extend(rows);
        match next {
            Some(after) => self.scan_table_rows(space, Some(after)),
            None => self.scan_table_rows(space + 1, None),
        }
    }

    fn write_bucket_deletes(&mut self) -> Turn {
        let bucket = self.bucket.as_bytes().to_vec();
        let mut deletes = vec![
            (S3_BUCKET_KEYSPACE, bucket.clone().into()),
            // A bucket created again under this name starts without encryption.
            (BUCKET_ENCRYPTION_KEYSPACE, bucket.clone().into()),
            (RENAME_MOVE_KEYSPACE, bucket.clone().into()),
            (RENAME_TOTAL_KEYSPACE, bucket.clone().into()),
            (MIGRATION_AHEAD_KEYSPACE, bucket.clone().into()),
            (LINKED_JOB_KEYSPACE, bucket.clone().into()),
            // A bucket created again under this name goes on with no change, move or check.
            (TRANSITION_KEYSPACE, bucket.clone().into()),
            (TRANSITION_QUEUE_KEYSPACE, bucket.clone().into()),
            (COMPRESSION_MIGRATION_KEYSPACE, bucket.clone().into()),
            (COMPRESSION_QUEUE_KEYSPACE, bucket.clone().into()),
            (STORAGE_CHECK_KEYSPACE, bucket.clone().into()),
            (CHECK_QUEUE_KEYSPACE, bucket.clone().into()),
            // A bucket created again under this name starts without its predecessor's count.
            (COVERAGE_COUNT_KEYSPACE, bucket.clone().into()),
            (COUNT_QUEUE_KEYSPACE, bucket.clone().into()),
            // A bucket created again under this name is no table bucket unless created as one.
            (TABLE_BUCKET_KEYSPACE, bucket.clone().into()),
            (BUCKET_CREATION_KEYSPACE, bucket.into()),
            (USAGE_STATS_KEYSPACE, usage_bucket_key(&self.bucket).into()),
        ];
        if let Some(group_id) = self.group_id {
            let key = crate::s3::bucket::key::rows::group_bucket_key(group_id, &self.bucket);
            deletes.push((GROUP_ENCRYPTED_KEYSPACE, key));
            let index = group_key(group_id, &self.bucket).into();
            deletes.push((TABLE_GROUP_KEYSPACE, index));
        }
        if let Some(bucket_id) = self.bucket_id {
            let id: Key = bucket_id.to_bytes().to_vec().into();
            deletes.push((ABE_DUE_KEYSPACE, id.clone()));
            deletes.push((ABE_REISSUE_KEYSPACE, id.clone()));
            deletes.push((ABE_REKEY_KEYSPACE, id));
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
            BLOB_CLEANUP_KEYSPACE,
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
#[path = "provider_link_tests.rs"]
mod link_tests;

#[cfg(test)]
#[path = "delete_tests.rs"]
mod test;
