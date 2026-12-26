//! Reads the rows that stay as they are in the form of this release, so that a form which nobody
//! expected stops the migration.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::{OldNode, RowError, decode};
use aruna_core::compute::identity::BackendConfigRecord;
use aruna_core::compute::quota::JobReservationRecord;
use aruna_core::document::{DocumentSyncConflict, ShardManifestEntry};
use aruna_core::git;
use aruna_core::keyspaces as names;
use aruna_core::metadata;
use aruna_core::repository::link::{LinkQueueEntry, RepositoryLink};
use aruna_core::secret_registers::SecretDocument;
use aruna_core::secrets::SecretRecord;
use aruna_core::structs::assistant_chat::{
    AssistantChatHead, AssistantChatTotals, AssistantChatTurn,
};
use aruna_core::structs::central_assistant::{AssistantUsage, CentralAssistant};
use aruna_core::structs::execution::email::EmailPreference;
use aruna_core::structs::execution::harvest::{
    HarvestProvenance, HarvestSource, RepositoryConnector,
};
use aruna_core::structs::execution::job::family::JobRecordEnvelope;
use aruna_core::structs::execution::job::key_wait::KeyWait;
use aruna_core::structs::execution::job::launch::{LaunchRecord, LocalCrate};
use aruna_core::structs::execution::job::local::{
    AttemptControl, JobRecord, RunCrateStatus, RunLink,
};
use aruna_core::structs::execution::job::prune::FamilyTombstone;
use aruna_core::structs::execution::job::record_rows::{
    ConflictRecord, OutboxEntry, PendingRecord, ProjectionCache,
};
use aruna_core::structs::execution::job::rows::ClaimGuard;
use aruna_core::structs::execution::notification_watch::{QueuedWatchEvent, WatchSubscription};
use aruna_core::structs::execution::offered_directory::OfferedDirectory;
use aruna_core::structs::execution::source_connector::{SourceConnector, SourceConnectorSecret};
use aruna_core::structs::execution::webhook::WebhookSubscription;
use aruna_core::structs::execution::workflow::{ToolRecord, WorkflowRecord, WorkflowVersionRecord};
use aruna_core::structs::execution::workflow_run::{
    WorkflowCacheRecord, WorkflowRunRecord, WorkflowTaskRecord,
};
use aruna_core::structs::identity::admin_audit::AdminAuditRecord;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::RealmAuthorizationDocument;
use aruna_core::structs::identity::s3_session::S3Session;
use aruna_core::structs::identity::user::User;
use aruna_core::structs::identity::user::session::UserSession;
use aruna_core::structs::identity::user::vault::{UserKeyRecord, VaultRevision};
use aruna_core::structs::persistent_id::PersistentIdMapping;
use aruna_core::structs::placement::coverage::CoverageCount;
use aruna_core::structs::placement::node_subject::NodeSubjectRecord;
use aruna_core::structs::placement::policy::document::PlacementPolicyDocument;
use aruna_core::structs::storage::abe::{AbeParameters, ObjectEnvelope};
use aruna_core::structs::storage::abe_access::{KeyGrant, KeyRequest};
use aruna_core::structs::storage::backend_import::{
    BackendImport, ImportedObject, RenameRequest, RenameTotal, WriteIntent,
};
use aruna_core::structs::storage::blob::{
    BackendLocation, BlobCleanupWork, BlobQuarantineRecord, BlobVersion, BucketInfo,
    CurrentVersionPointer, ManagedCopyRecord, UserAccess,
};
use aruna_core::structs::storage::broken::StorageCheck;
use aruna_core::structs::storage::bucket_metadata::StoredMetadata;
use aruna_core::structs::storage::cleanup::ReclaimCandidate;
use aruna_core::structs::storage::data::link::LinkPosting;
use aruna_core::structs::storage::delete_audit::BlobAuditRecord;
use aruna_core::structs::storage::discovery::DiscoveryRules;
use aruna_core::structs::storage::distribution::accounting::RangeAccount;
use aruna_core::structs::storage::distribution::bootstrap::BootstrapCursor;
use aruna_core::structs::storage::distribution::inventory::{
    Entry, HeadEntry, IndexEntry, Position, VersionEntry,
};
use aruna_core::structs::storage::distribution::on_use::{Attachment, FillClaim};
use aruna_core::structs::storage::distribution::snapshot::DistributionView;
use aruna_core::structs::storage::distribution::source_root::SourceRoot;
use aruna_core::structs::storage::encryption::{
    BucketEncryption, BucketHolder, BucketKeyRecord, SealedCopy,
};
use aruna_core::structs::storage::format::{CompressionMigration, MigrationAhead};
use aruna_core::structs::storage::key_audit::BucketAuditRecord;
use aruna_core::structs::storage::linked_job::LinkedJob;
use aruna_core::structs::storage::metadata_registry::{
    MetadataAuditRecord, MetadataRegistryRecord,
};
use aruna_core::structs::storage::mirror_repair::SyncMirrorRecord;
use aruna_core::structs::storage::multipart::{MultipartPart, MultipartUpload, UploadReceipt};
use aruna_core::structs::storage::replication_queue::{BlobJobRecord, LiveObligationRecord};
use aruna_core::structs::storage::routing::GroupStorageRouting;
use aruna_core::structs::storage::share::ShareUses;
use aruna_core::structs::storage::storage_purge::{StoragePurgeCheckpoint, StoragePurgeFence};
use aruna_core::structs::storage::table_bucket::TableBucket;
use aruna_core::structs::storage::transition::EncryptionTransition;
use aruna_core::structs::sync_relationship::SyncRelationship;
use aruna_core::task::PersistedTaskTimer;
use aruna_core::user::id::UserId;
use aruna_ops_data::metadata::raw_events::RawRevisionState;
use aruna_ops_data::s3::object::metadata::ReferenceRefreshRecord;
use aruna_ops_identity::placement::policy::cache::PolicyCacheEntry;
use aruna_ops_work::jobs::lifecycle::witness::arm::{WitnessDeadline, WitnessExplain};
use serde::de::DeserializeOwned;
use std::collections::BTreeSet;
use std::fmt::Display;

/// Reads a row of `old` that no step rewrites. Answers whether this command knows its form: the
/// others are counters, progress or bytes of their own, and nobody looks at them.
pub(super) fn read_row(
    old: &OldNode,
    name: &str,
    key: &[u8],
    value: &[u8],
) -> Result<bool, RowError> {
    match name {
        names::ACTIVE_USER_KEYSPACE
        | names::CHECK_QUEUE_KEYSPACE
        | names::CLAIM_INDEX_KEYSPACE
        | names::COMPRESSION_QUEUE_KEYSPACE
        | names::CONTENT_INDEX_KEYSPACE
        | names::COPY_OWNER_KEYSPACE
        | names::DOCUMENT_LINK_KEYSPACE
        | names::GROUP_ENCRYPTED_KEYSPACE
        | names::JOB_INDEX_KEYSPACE
        | names::MATERIALIZATION_JOB_KEYSPACE
        | names::METADATA_CHECKPOINT_KEYSPACE
        | names::OWNER_INDEX_KEYSPACE
        | names::PATHS_INDEX_KEYSPACE
        | names::PENDING_PROJECTION_KEYSPACE
        | names::PRUNE_INDEX_KEYSPACE
        | names::REFRESH_DUE_KEYSPACE
        | names::TOKEN_GRANT_KEYSPACE
        | names::TRANSITION_CLEANUP_KEYSPACE
        | names::COUNT_QUEUE_KEYSPACE
        | names::LINK_CHANGE_KEYSPACE
        | names::RECEIPT_EXPIRY_KEYSPACE
        | names::TABLE_GROUP_KEYSPACE => empty(value)?,
        names::DOCUMENT_INDEX_KEYSPACE => read::<MetadataRegistryRecord>(value)?,
        names::IRI_INDEX_KEYSPACE => read::<metadata::IriIndexRecord>(value)?,
        names::DATA_LINK_KEYSPACE => read::<LinkPosting>(value)?,
        names::COMMIT_MESSAGE_KEYSPACE => read::<String>(value)?,
        names::METADATA_ACTOR_KEYSPACE => read::<metadata::MetadataActor>(value)?,
        names::GRAPH_LIFECYCLE_KEYSPACE => read::<metadata::GraphLifecycleRecord>(value)?,
        names::PRUNE_JOB_KEYSPACE => read::<metadata::GraphPruneRecord>(value)?,
        names::MATERIALIZATION_STATUS_KEYSPACE => {
            read::<metadata::MaterializationStatusRecord>(value)?
        }
        names::VALIDATION_STATUS_KEYSPACE => read::<metadata::ProfileValidationStatus>(value)?,
        names::DOCUMENT_JOB_KEYSPACE => read::<metadata::MetadataMaterializationRecord>(value)?,
        names::DEAD_LETTER_KEYSPACE => read::<metadata::DeadLetterRecord>(value)?,
        names::RAW_REVISION_KEYSPACE => read::<RawRevisionState>(value)?,
        names::METADATA_AUDIT_KEYSPACE => read::<MetadataAuditRecord>(value)?,
        names::GIT_RECORD_KEYSPACE => read::<git::GitRecord>(value)?,
        names::GIT_PACK_KEYSPACE => read::<git::GitPackRecord>(value)?,
        git::STATUS => read::<git::GitStatus>(value)?,
        git::LOCAL_OBJECTS => read::<git::StoredObject>(value)?,
        git::PENDING => read::<git::PendingMerge>(value)?,
        names::SHARD_MANIFEST_KEYSPACE => read::<ShardManifestEntry>(value)?,
        names::SYNC_CONFLICT_KEYSPACE => read::<DocumentSyncConflict>(value)?,
        names::GROUP_KEYSPACE => read::<Group>(value)?,
        names::USER_KEYSPACE => read::<User>(value)?,
        names::AUTH_KEYSPACE => match key.len() {
            16 => read::<GroupAuthorizationDocument>(value)?,
            32 => read::<RealmAuthorizationDocument>(value)?,
            _ => return Err(RowError::unreadable("its key names no group or realm")),
        },
        names::SUBJECT_CLAIMS_KEYSPACE => read::<BTreeSet<UserId>>(value)?,
        names::SUBJECT_INDEX_KEYSPACE => {
            UserId::from_storage_key(value).map_err(RowError::unreadable)?;
        }
        names::ID_MAPPING_KEYSPACE => read::<PersistentIdMapping>(value)?,
        names::PLACEMENT_POLICY_KEYSPACE => read::<PlacementPolicyDocument>(value)?,
        names::TASK_TIMER_KEYSPACE => read::<PersistedTaskTimer>(value)?,
        names::USER_SESSION_KEYSPACE => read::<UserSession>(value)?,
        names::VAULT_REVISION_KEYSPACE => read::<VaultRevision>(value)?,
        names::USER_KEY_KEYSPACE => read::<UserKeyRecord>(value)?,
        names::CHAT_HEAD_KEYSPACE => read::<AssistantChatHead>(value)?,
        names::CHAT_TURN_KEYSPACE => read::<AssistantChatTurn>(value)?,
        names::CENTRAL_ASSISTANT_KEYSPACE => read::<CentralAssistant>(value)?,
        names::ASSISTANT_USAGE_KEYSPACE => read::<AssistantUsage>(value)?,
        names::BLOB_LOCATIONS_KEYSPACE | names::PENDING_LOCATION_KEYSPACE => {
            read::<BackendLocation>(value)?
        }
        names::BLOB_CLEANUP_KEYSPACE => read::<BlobCleanupWork>(value)?,
        names::BLOB_RECLAIM_KEYSPACE => read::<ReclaimCandidate>(value)?,
        names::BLOB_QUARANTINE_KEYSPACE => read::<BlobQuarantineRecord>(value)?,
        names::COMPRESSION_MIGRATION_KEYSPACE => read::<CompressionMigration>(value)?,
        names::RENAME_MOVE_KEYSPACE => read::<RenameRequest>(value)?,
        names::RENAME_TOTAL_KEYSPACE => read::<RenameTotal>(value)?,
        names::MIGRATION_AHEAD_KEYSPACE => read::<MigrationAhead>(value)?,
        names::LINKED_JOB_KEYSPACE => read::<LinkedJob>(value)?,
        names::STORAGE_CHECK_KEYSPACE => read::<StorageCheck>(value)?,
        names::BUCKET_KEY_KEYSPACE => checked(value, BucketKeyRecord::from_bytes)?,
        names::ABE_PARAMETERS_KEYSPACE => checked(value, AbeParameters::from_bytes)?,
        names::ABE_EPOCH_KEYSPACE | names::ABE_DUE_KEYSPACE => sized(value, 8)?,
        names::ABE_ENVELOPE_KEYSPACE => checked(value, ObjectEnvelope::from_bytes)?,
        names::ABE_REQUEST_KEYSPACE => checked(value, KeyRequest::from_bytes)?,
        names::ABE_GRANT_KEYSPACE => checked(value, KeyGrant::from_bytes)?,
        names::BUCKET_HOLDER_KEYSPACE => read::<BucketHolder>(value)?,
        names::KEY_COPY_KEYSPACE => read::<SealedCopy>(value)?,
        names::BUCKET_ENCRYPTION_KEYSPACE => checked(value, BucketEncryption::from_bytes)?,
        names::BUCKET_AUDIT_KEYSPACE => read::<BucketAuditRecord>(value)?,
        names::TRANSITION_KEYSPACE => read::<EncryptionTransition>(value)?,
        names::MANAGED_COPY_KEYSPACE => checked(value, ManagedCopyRecord::from_bytes)?,
        names::BLOB_HEAD_KEYSPACE => read::<CurrentVersionPointer>(value)?,
        names::BLOB_VERSIONS_KEYSPACE => checked(value, BlobVersion::from_bytes)?,
        names::DELETE_AUDIT_KEYSPACE | names::DELETE_TRAIL_KEYSPACE => {
            read::<BlobAuditRecord>(value)?
        }
        names::USER_ACCESS_KEYSPACE => read::<UserAccess>(value)?,
        names::ACCESS_OWNER_KEYSPACE
        | names::SESSION_OWNER_KEYSPACE
        | names::USER_OWNER_KEYSPACE
        | names::PROVIDER_OWNER_KEYSPACE => read::<BTreeSet<String>>(value)?,
        names::S3_SESSION_KEYSPACE => read::<S3Session>(value)?,
        names::S3_BUCKET_KEYSPACE => checked(value, BucketInfo::from_bytes)?,
        names::BUCKET_METADATA_KEYSPACE => read::<StoredMetadata>(value)?,
        names::RELATIONSHIP_OUT_KEYSPACE | names::RELATIONSHIP_IN_KEYSPACE => {
            checked(value, SyncRelationship::from_bytes)?
        }
        names::MIRROR_REPAIR_KEYSPACE => read::<SyncMirrorRecord>(value)?,
        names::UPLOAD_KEYSPACE => checked(value, MultipartUpload::from_bytes)?,
        names::UPLOAD_PART_KEYSPACE => read::<MultipartPart>(value)?,
        names::PURGE_FENCE_KEYSPACE => read::<StoragePurgeFence>(value)?,
        names::PURGE_CHECKPOINT_KEYSPACE => read::<StoragePurgeCheckpoint>(value)?,
        names::REPLICATION_JOB_KEYSPACE => checked(value, BlobJobRecord::from_bytes)?,
        names::REPLICATION_OBLIGATION_KEYSPACE => read::<LiveObligationRecord>(value)?,
        names::REFRESH_JOB_KEYSPACE => read::<ReferenceRefreshRecord>(value)?,
        names::NODE_SUBJECT_KEYSPACE => checked(value, NodeSubjectRecord::from_bytes)?,
        names::WATCH_SUBSCRIPTIONS_KEYSPACE => read::<WatchSubscription>(value)?,
        names::STORAGE_ROUTING_KEYSPACE => read::<GroupStorageRouting>(value)?,
        names::BACKEND_IMPORT_KEYSPACE => read::<BackendImport>(value)?,
        names::IMPORTED_OBJECT_KEYSPACE => read::<ImportedObject>(value)?,
        names::IMPORT_INTENT_KEYSPACE => read::<WriteIntent>(value)?,
        names::IMPORT_PATTERN_KEYSPACE => read::<Vec<String>>(value)?,
        names::IMPORT_DISCOVERY_KEYSPACE => read::<DiscoveryRules>(value)?,
        names::OFFERED_DIRECTORY_KEYSPACE => read::<OfferedDirectory>(value)?,
        names::SOURCE_INDEX_KEYSPACE => read::<SourceConnector>(value)?,
        names::CONNECTOR_INDEX_KEYSPACE => read::<RepositoryConnector>(value)?,
        names::HARVEST_SOURCE_KEYSPACE => read::<HarvestSource>(value)?,
        names::HARVEST_PROVENANCE_KEYSPACE => read::<HarvestProvenance>(value)?,
        names::REPOSITORY_LINK_KEYSPACE => read::<RepositoryLink>(value)?,
        names::LINK_QUEUE_KEYSPACE => read::<LinkQueueEntry>(value)?,
        names::JOB_KEYSPACE => read::<JobRecord>(value)?,
        names::RUN_CRATE_KEYSPACE => read::<RunCrateStatus>(value)?,
        names::RUN_LINK_KEYSPACE => read::<RunLink>(value)?,
        names::LOCAL_CRATE_KEYSPACE => read::<LocalCrate>(value)?,
        names::ATTEMPT_CONTROL_KEYSPACE => read::<AttemptControl>(value)?,
        names::LAUNCH_RECORD_KEYSPACE => read::<LaunchRecord>(value)?,
        names::JOB_CLAIM_KEYSPACE => read::<ClaimGuard>(value)?,
        names::FAMILY_TOMBSTONE_KEYSPACE => read::<FamilyTombstone>(value)?,
        names::JOB_RESERVATION_KEYSPACE => read::<JobReservationRecord>(value)?,
        names::KEY_WAIT_KEYSPACE => match key.first() {
            Some(b'j') => read::<Vec<KeyWait>>(value)?,
            Some(b'k') => empty(value)?,
            // Jobs of other nodes, with the user each one runs for.
            Some(b'r' | b'd') => read::<AuthContext>(value)?,
            _ => return Err(RowError::unreadable("its key names no waiting job")),
        },
        names::FAMILY_RECORD_KEYSPACE | names::OUTPUT_RECORD_KEYSPACE => {
            read::<JobRecordEnvelope>(value)?
        }
        names::FAMILY_PENDING_KEYSPACE => read::<PendingRecord>(value)?,
        names::FAMILY_CONFLICT_KEYSPACE => read::<ConflictRecord>(value)?,
        names::FAMILY_OUTBOX_KEYSPACE => read::<OutboxEntry>(value)?,
        names::FAMILY_PROJECTION_KEYSPACE => read::<ProjectionCache>(value)?,
        names::WITNESS_DEADLINE_KEYSPACE => read::<WitnessDeadline>(value)?,
        names::PLAN_EXPLAIN_KEYSPACE => read::<WitnessExplain>(value)?,
        names::ROOT_RECORD_KEYSPACE => read::<SourceRoot>(value)?,
        names::RANGE_ACCOUNT_KEYSPACE => read::<RangeAccount>(value)?,
        names::BOOTSTRAP_KEYSPACE => read::<BootstrapCursor>(value)?,
        names::ATTACHMENT_KEYSPACE => read::<Attachment>(value)?,
        names::FILL_CLAIM_KEYSPACE => read::<FillClaim>(value)?,
        names::DISTRIBUTION_KEYSPACE => read::<DistributionView>(value)?,
        names::VERSION_INDEX_KEYSPACE => read::<IndexEntry>(value)?,
        names::INVENTORY_KEYSPACE => {
            let position = Position::decode(key).map_err(RowError::unreadable)?;
            match position.entry {
                Entry::Head => read::<HeadEntry>(value)?,
                Entry::Version { .. } => read::<VersionEntry>(value)?,
                Entry::Upload(_) => return Err(RowError::unreadable("it is an upload")),
            }
        }
        names::CONNECTOR_SECRET_KEYSPACE => {
            read::<SourceConnectorSecret>(&old.open_sealed(name, key, value)?)?
        }
        names::SHARE_USE_KEYSPACE => read::<ShareUses>(value)?,
        names::POLICY_CACHE_KEYSPACE => checked(value, PolicyCacheEntry::from_bytes)?,
        names::VISIBILITY_INDEX_KEYSPACE => sized(value, 8)?,
        names::DEDUP_INDEX_KEYSPACE => sized(value, 48)?,
        names::ADMIN_AUDIT_KEYSPACE => read::<AdminAuditRecord>(value)?,
        names::CHAT_TOTAL_KEYSPACE => read::<AssistantChatTotals>(value)?,
        names::COMPUTE_BACKEND_KEYSPACE => read::<BackendConfigRecord>(value)?,
        names::COVERAGE_COUNT_KEYSPACE => read::<CoverageCount>(value)?,
        names::NODE_SECRETS_KEYSPACE => read::<SecretRecord>(value)?,
        names::OWNER_SECRETS_KEYSPACE => read::<SecretDocument>(value)?,
        names::EMAIL_SETTINGS_KEYSPACE => read::<EmailPreference>(value)?,
        names::WEBHOOK_SETTINGS_KEYSPACE => read::<WebhookSubscription>(value)?,
        names::WATCH_OUTBOX_KEYSPACE => read::<QueuedWatchEvent>(value)?,
        names::TABLE_BUCKET_KEYSPACE => read::<TableBucket>(value)?,
        names::UPLOAD_RECEIPT_KEYSPACE => read::<UploadReceipt>(value)?,
        names::WORKFLOW_KEYSPACE => read::<WorkflowRecord>(value)?,
        names::WORKFLOW_VERSION_KEYSPACE => read::<WorkflowVersionRecord>(value)?,
        names::WORKFLOW_TOOL_KEYSPACE => read::<ToolRecord>(value)?,
        names::WORKFLOW_RUN_KEYSPACE => read::<WorkflowRunRecord>(value)?,
        names::WORKFLOW_TASK_KEYSPACE => read::<WorkflowTaskRecord>(value)?,
        names::WORKFLOW_CACHE_KEYSPACE => read::<WorkflowCacheRecord>(value)?,
        _ => return Ok(false),
    }
    Ok(true)
}

/// Reads a value that holds a `T` and nothing after it.
fn read<T: DeserializeOwned>(value: &[u8]) -> Result<(), RowError> {
    decode::<T>(value).map(drop)
}

/// Reads a value like [`read`] and lets its type `check` what it means.
fn checked<T: DeserializeOwned, E: Display>(
    value: &[u8],
    check: impl FnOnce(&[u8]) -> Result<T, E>,
) -> Result<(), RowError> {
    read::<T>(value)?;
    check(value).map(drop).map_err(RowError::unreadable)
}

fn empty(value: &[u8]) -> Result<(), RowError> {
    sized(value, 0)
}

fn sized(value: &[u8], bytes: usize) -> Result<(), RowError> {
    match value.len() == bytes {
        true => Ok(()),
        false => Err(RowError::unreadable(format!(
            "it has {} bytes instead of {bytes}",
            value.len()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::super::kinds::{Kind, kind_of};
    use super::super::tests::OldFolder;
    use super::*;
    use crate::tests::fixtures::named_kind;
    use aruna_core::structs::identity::realm::RealmId;

    /// The old rows are read, and a byte after any value whose form is known is found.
    #[test]
    fn forms_are_exact() {
        for number in 1..=6 {
            let folder = OldFolder::new(named_kind(), number);
            let old = folder.open();
            let (mut known, mut odd) = (0, BTreeSet::new());
            for name in old.names().unwrap() {
                if !matches!(kind_of(&name), Some(Kind::Keep | Kind::Rights)) {
                    continue;
                }
                for row in old.rows(&name).unwrap() {
                    let (key, value) = row.unwrap();
                    let longer = [&value[..], &[0]].concat();
                    match read_row(&old, &name, &key, &value) {
                        Ok(true) if read_row(&old, &name, &key, &longer).is_err() => known += 1,
                        Ok(false) => {}
                        _ => drop(odd.insert(name.clone())),
                    }
                }
            }
            assert!(odd.is_empty(), "node {number}: {odd:?}");
            assert!(known > 900, "{known}");
        }
    }

    /// Forms that no packed realm holds, as the writers of release 3.0.0-alpha.159 stored them.
    #[test]
    fn written_forms_read() {
        let folder = OldFolder::new(named_kind(), 1);
        let old = folder.open();
        let bytes = |value: Result<Vec<u8>, postcard::Error>| value.unwrap();
        let metadata = StoredMetadata {
            incarnation: 2,
            metadata: Default::default(),
        };
        let metadata = bytes(postcard::to_allocvec(&metadata));
        let patterns = bytes(postcard::to_allocvec(&["old/{id}"].to_vec()));
        let rules = bytes(postcard::to_allocvec(&DiscoveryRules::default()));
        let auth = AuthContext::new(UserId::nil(RealmId([1; 32])), RealmId([1; 32]));
        let auth = bytes(postcard::to_allocvec(&auth));
        let waits = bytes(postcard::to_allocvec(&Vec::<KeyWait>::new()));
        let wait = |prefix, bytes| [&[prefix][..], &vec![0; bytes]].concat();
        for (name, key, value) in [
            (
                names::BUCKET_METADATA_KEYSPACE,
                b"bucket".to_vec(),
                metadata,
            ),
            (names::IMPORT_PATTERN_KEYSPACE, vec![1; 16], patterns),
            (names::IMPORT_DISCOVERY_KEYSPACE, vec![1; 32], rules),
            (names::KEY_WAIT_KEYSPACE, wait(b'j', 16), waits),
            (names::KEY_WAIT_KEYSPACE, wait(b'k', 40), Vec::new()),
            (names::KEY_WAIT_KEYSPACE, wait(b'r', 72), auth.clone()),
            (names::KEY_WAIT_KEYSPACE, wait(b'd', 72), auth),
        ] {
            let read = read_row(&old, name, &key, &value);
            assert!(matches!(read, Ok(true)), "{name}: {read:?}");
            let longer = [&value[..], &[0]].concat();
            assert!(read_row(&old, name, &key, &longer).is_err(), "{name}");
        }
    }

    #[test]
    fn sealed_rows_open() {
        let folder = OldFolder::new(named_kind(), 1);
        let old = folder.open();
        let name = names::CONNECTOR_SECRET_KEYSPACE;
        let (key, value) = old.rows(name).unwrap().next().unwrap().unwrap();
        assert!(read_row(&old, name, &key, &value).unwrap());
        // A sealed value opens only in its own row.
        assert!(read_row(&old, name, b"another key", &value).is_err());
    }
}
