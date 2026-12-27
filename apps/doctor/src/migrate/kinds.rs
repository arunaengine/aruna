//! Names every kind of data that a stopped node of release 3.0.0-alpha.159 or 3.0.0-alpha.232 can
//! hold, and what the migration does with it. Whatever has no name here stops the migration.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::release::Release;
use super::rows::Run;
use super::{
    admin_events, announce, documents, earlier_rows, events, graphs, later_rows, postings,
    sync_store,
};
use aruna_core::git;
use aruna_core::keyspaces as names;
use aruna_core::structs::placement::policy::attachment as policies;
use aruna_storage::snapshot::BACKUP_SOCKET;
use commonstorage::DatabaseKind;
use commonstorage::backup::BackupError;

/// Gives each row of one keyspace its place in the new node.
pub(super) type Step = fn(&mut Run<'_>, &str) -> Result<(), BackupError>;

/// What becomes of the rows of one keyspace.
#[derive(Clone, Copy, Debug)]
pub(super) enum Kind {
    /// They stay as they are.
    Keep,
    /// They stay as they are until the realm decides once over its rights, users and settings.
    Rights,
    /// They get another form or place.
    Step(Step),
    /// They are left out: no code reads them any more, or they are true only of the old history.
    Drop,
    /// No server of the release has such rows: it did not know them, or its first step moved them, or
    /// only the devices of users have them.
    Absent,
}

/// The kind of the rows in the keyspace `name` of a node of `release`. The names of the two databases
/// beside that of the node begin with the prefix their rows have in one database.
pub(super) fn kind_in(release: Release, name: &str) -> Option<Kind> {
    // The earlier release did not have such rows.
    let later = |kind| match release {
        Release::Alpha159 => Kind::Absent,
        Release::Alpha231 | Release::Alpha232 => kind,
    };
    if name == names::CRAQLE_ROWS_KEYSPACE {
        return Some(Kind::Absent);
    }
    if let Some(name) = name.strip_prefix(names::GRAPH_SPACE_PREFIX) {
        let is_known = GRAPH_KEYSPACES.contains(&name);
        return is_known.then_some(Kind::Step(graphs::move_graphs));
    }
    if let Some(name) = name.strip_prefix(names::SYNC_SPACE_PREFIX) {
        let is_known = SYNC_KEYSPACES.contains(&name) || name.starts_with("bootstrap-");
        return is_known.then_some(Kind::Step(sync_store::leave_history));
    }
    Some(match name {
        names::AUTH_KEYSPACE
        | names::GROUP_KEYSPACE
        | names::USER_KEYSPACE
        | names::DOCUMENT_CONFLICT_KEYSPACE
        | names::OWNER_INDEX_KEYSPACE
        | names::SUBJECT_INDEX_KEYSPACE
        | names::SUBJECT_CLAIMS_KEYSPACE
        | names::DISTRIBUTION_KEYSPACE
        | names::DISTRIBUTION_PUBLISHER_KEYSPACE => Kind::Rights,
        names::DISTRIBUTION_PARKED_KEYSPACE | names::PARKED_INDEX_KEYSPACE => {
            Kind::Step(admin_events::list_parked)
        }
        names::EVENT_LOG_KEYSPACE => Kind::Step(events::rewrite_events),
        names::EVENT_SIZE_KEYSPACE => Kind::Step(events::drop_sizes),
        names::METADATA_INDEX_KEYSPACE => Kind::Step(documents::index_documents),
        names::DOCUMENT_LIFECYCLE_KEYSPACE => Kind::Step(documents::keep_deletes),
        names::SYNC_REVISION_KEYSPACE => Kind::Step(documents::keep_revisions),
        names::DOCUMENT_IRI_KEYSPACE => Kind::Step(postings::list_postings),
        names::GROUP_DELETE_KEYSPACE => Kind::Step(earlier_rows::renew_deletions),
        names::NOTIFICATION_INBOX_KEYSPACE => Kind::Step(earlier_rows::renew_notices),
        names::NOTIFICATION_OUTBOX_KEYSPACE => Kind::Step(earlier_rows::renew_outbox),
        names::OBJECT_METADATA_KEYSPACE => Kind::Step(earlier_rows::renew_summaries),
        names::ABE_REKEY_KEYSPACE => Kind::Step(earlier_rows::renew_passes),
        names::STORAGE_BACKEND_KEYSPACE | names::BACKEND_INDEX_KEYSPACE => {
            Kind::Step(earlier_rows::renew_storages)
        }
        names::SOURCE_ROOT_KEYSPACE => Kind::Step(earlier_rows::renew_roots),
        names::SCHEDULE_INDEX_KEYSPACE => Kind::Step(earlier_rows::split_queue),
        names::SHARE_LINK_KEYSPACE => Kind::Step(earlier_rows::renew_links),
        names::NODE_INFO_KEYSPACE => Kind::Step(earlier_rows::renew_facts),
        // The later release lets a revocation end as this one does.
        names::REALM_CONFIG_KEYSPACE | names::DOCUMENT_STATE_KEYSPACE
            if release == Release::Alpha232 =>
        {
            Kind::Rights
        }
        // The rest of both is left to the decision over the rights of the realm.
        names::REALM_CONFIG_KEYSPACE => Kind::Step(earlier_rows::renew_config),
        names::DOCUMENT_STATE_KEYSPACE => Kind::Step(earlier_rows::renew_state),
        names::SYNC_OUTBOX_KEYSPACE | names::OUTBOX_INDEX_KEYSPACE => {
            Kind::Step(announce::renew_outbox)
        }
        names::SHARD_MANIFEST_KEYSPACE => Kind::Step(announce::keep_listed),
        names::SYNC_QUARANTINE_KEYSPACE | names::QUARANTINE_USAGE_KEYSPACE => {
            Kind::Step(sync_store::report_refused)
        }
        names::APPLIED_OPS_KEYSPACE => Kind::Step(sync_store::leave_history),
        "metadata_create_acceptance"
        | "metadata_holders"
        | "metadata_raw_budgets"
        | "metadata_updated_index"
        // A stored proof would count for the new history too, though nobody compared that.
        | names::SHARD_VERIFICATION_KEYSPACE => Kind::Drop,
        "group_storage_backend_secret"
        | "source_connector_secret"
        | names::DEVICE_GRAPH_KEYSPACE
        | names::DEVICE_INTAKE_KEYSPACE
        | names::DEVICE_FENCE_KEYSPACE
        | names::MANAGEMENT_URL_KEYSPACE
        | names::NODE_NAME_KEYSPACE
        | names::NODE_PLACE_KEYSPACE
        | names::REALM_MARKER_KEYSPACE
        | names::REALM_REMOVAL_KEYSPACE
        | names::DEVICE_REPLICA_KEYSPACE
        | names::SYNC_STATE_KEYSPACE
        | names::SYNCED_FOLDER_KEYSPACE
        | names::SYNC_BASE_KEYSPACE
        | names::SYNC_UPLOAD_KEYSPACE
        | names::SYNC_LOG_KEYSPACE
        | names::SYNC_ORIGIN_KEYSPACE
        | names::ADMIN_WAITING_KEYSPACE
        | names::BLOB_OUTBOARD_KEYSPACE => Kind::Absent,
        names::DOCUMENT_INDEX_KEYSPACE
        | names::IRI_INDEX_KEYSPACE
        | names::DATA_LINK_KEYSPACE
        | names::DOCUMENT_LINK_KEYSPACE
        | names::VISIBILITY_INDEX_KEYSPACE
        | names::VISIBILITY_STATE_KEYSPACE
        | names::METADATA_AUDIT_KEYSPACE
        | names::METADATA_CHECKPOINT_KEYSPACE
        | names::COMMIT_MESSAGE_KEYSPACE
        | names::METADATA_ACTOR_KEYSPACE
        | names::GIT_RECORD_KEYSPACE
        | names::GIT_PACK_KEYSPACE
        | names::PENDING_PROJECTION_KEYSPACE
        | names::GRAPH_LIFECYCLE_KEYSPACE
        | names::PRUNE_JOB_KEYSPACE
        | names::MATERIALIZATION_STATUS_KEYSPACE
        | names::VALIDATION_STATUS_KEYSPACE
        | names::RAW_REVISION_KEYSPACE
        | names::MATERIALIZATION_JOB_KEYSPACE
        | names::DOCUMENT_JOB_KEYSPACE
        | names::DEAD_LETTER_KEYSPACE
        | names::MATERIALIZATION_PRUNE_KEYSPACE
        | names::DISTRIBUTION_ACCEPT_KEYSPACE
        | names::INVENTORY_KEYSPACE
        | names::UPLOAD_INVENTORY_KEYSPACE
        | names::VERSION_INDEX_KEYSPACE
        | names::CONTENT_INDEX_KEYSPACE
        | names::RANGE_INDEX_KEYSPACE
        | names::RANGE_ACCOUNT_KEYSPACE
        | names::RANGE_COUNTER_KEYSPACE
        | names::KEY_SAMPLE_KEYSPACE
        | names::DELEGATION_NONCE_KEYSPACE
        | names::CATCH_UP_KEYSPACE
        | names::BOOTSTRAP_KEYSPACE
        | names::ATTACHMENT_KEYSPACE
        | names::CACHE_ENTRY_KEYSPACE
        | names::CACHE_ORDER_KEYSPACE
        | names::FILL_CLAIM_KEYSPACE
        | names::SYNC_CONFLICT_KEYSPACE
        | names::SYNC_PLACEMENT_KEYSPACE
        | names::WRITE_FENCE_KEYSPACE
        | names::PLACEMENT_POLICY_KEYSPACE
        | names::POLICY_CACHE_KEYSPACE
        | names::TASK_TIMER_KEYSPACE
        | names::USER_SESSION_KEYSPACE
        | names::USER_OWNER_KEYSPACE
        | names::VAULT_REVISION_KEYSPACE
        | names::VAULT_RETIRED_KEYSPACE
        | names::USER_KEY_KEYSPACE
        | names::ASSISTANT_PROVIDER_KEYSPACE
        | names::PROVIDER_OWNER_KEYSPACE
        | names::CHAT_HEAD_KEYSPACE
        | names::CHAT_TURN_KEYSPACE
        | names::CENTRAL_ASSISTANT_KEYSPACE
        | names::ASSISTANT_USAGE_KEYSPACE
        | names::BLOB_LOCATIONS_KEYSPACE
        | names::BLOB_CLEANUP_KEYSPACE
        | names::BLOB_RECLAIM_KEYSPACE
        | names::COMPRESSION_MIGRATION_KEYSPACE
        | names::COMPRESSION_QUEUE_KEYSPACE
        | names::RENAME_MOVE_KEYSPACE
        | names::RENAME_TOTAL_KEYSPACE
        | names::MOVE_HANDOVER_KEYSPACE
        | names::MIGRATION_AHEAD_KEYSPACE
        | names::CLEANUP_CURSOR_KEYSPACE
        | names::LINKED_JOB_KEYSPACE
        | names::DELETE_CLAIM_KEYSPACE
        | names::CLAIM_INDEX_KEYSPACE
        | names::RENAMED_ROW_KEYSPACE
        | names::STORAGE_CHECK_KEYSPACE
        | names::CHECK_QUEUE_KEYSPACE
        | names::BROKEN_VERSION_KEYSPACE
        | names::HIDDEN_RESERVATION_KEYSPACE
        | names::BUCKET_KEY_KEYSPACE
        | names::ABE_PARAMETERS_KEYSPACE
        | names::ABE_EPOCH_KEYSPACE
        | names::ABE_ENVELOPE_KEYSPACE
        | names::ABE_VERSION_KEYSPACE
        | names::ABE_ARCHIVE_KEYSPACE
        | names::ABE_REQUEST_KEYSPACE
        | names::ABE_GRANT_KEYSPACE
        | names::ABE_PENDING_KEYSPACE
        | names::ABE_COPY_KEYSPACE
        | names::BUCKET_HOLDER_KEYSPACE
        | names::KEY_COPY_KEYSPACE
        | names::BUCKET_ENCRYPTION_KEYSPACE
        | names::GROUP_ENCRYPTED_KEYSPACE
        | names::BUCKET_AUDIT_KEYSPACE
        | names::PENDING_LOCATION_KEYSPACE
        | names::COPY_OWNER_KEYSPACE
        | names::TRANSITION_KEYSPACE
        | names::TRANSITION_QUEUE_KEYSPACE
        | names::TRANSITION_CLEANUP_KEYSPACE
        | names::KEY_WAIT_KEYSPACE
        | names::PENDING_RECLAIM_KEYSPACE
        | names::BUCKET_RECOVERY_KEYSPACE
        | names::TOKEN_GRANT_KEYSPACE
        | names::PENDING_CLAIM_KEYSPACE
        | names::COPY_WAIT_KEYSPACE
        | names::PLAINTEXT_COPY_KEYSPACE
        | names::ABE_DUE_KEYSPACE
        | names::ABE_REISSUE_KEYSPACE
        | names::BLOB_QUARANTINE_KEYSPACE
        | names::MANAGED_COPY_KEYSPACE
        | names::BLOB_HEAD_KEYSPACE
        | names::BLOB_VERSIONS_KEYSPACE
        | names::DELETE_AUDIT_KEYSPACE
        | names::DELETE_TRAIL_KEYSPACE
        | names::PATHS_INDEX_KEYSPACE
        | names::USER_ACCESS_KEYSPACE
        | names::ACCESS_OWNER_KEYSPACE
        | names::S3_SESSION_KEYSPACE
        | names::SESSION_OWNER_KEYSPACE
        | names::SESSION_EXPIRY_KEYSPACE
        | names::S3_BUCKET_KEYSPACE
        | names::BUCKET_METADATA_KEYSPACE
        | names::BUCKET_RELEASE_KEYSPACE
        | names::BUCKET_CREATION_KEYSPACE
        | names::RELATIONSHIP_OUT_KEYSPACE
        | names::RELATIONSHIP_IN_KEYSPACE
        | names::MIRROR_REPAIR_KEYSPACE
        | names::SYNC_REFERENCE_KEYSPACE
        | names::UPLOAD_KEYSPACE
        | names::UPLOAD_PART_KEYSPACE
        | names::PURGE_FENCE_KEYSPACE
        | names::PURGE_CHECKPOINT_KEYSPACE
        | names::PURGE_FILES_KEYSPACE
        | names::REPLICATION_JOB_KEYSPACE
        | names::REPLICATION_OBLIGATION_KEYSPACE
        | names::REFRESH_JOB_KEYSPACE
        | names::REFRESH_DUE_KEYSPACE
        | names::USAGE_STATS_KEYSPACE
        | names::NODE_STATS_KEYSPACE
        | names::NODE_SUBJECT_KEYSPACE
        | names::PRUNE_INDEX_KEYSPACE
        | names::WATCH_SUBSCRIPTIONS_KEYSPACE
        | names::WATCH_INTEREST_KEYSPACE
        | names::NOTIFICATION_CUTOFF_KEYSPACE
        | names::STORAGE_ROUTING_KEYSPACE
        | names::BACKEND_IMPORT_KEYSPACE
        | names::IMPORTED_OBJECT_KEYSPACE
        | names::BACKEND_VERSION_KEYSPACE
        | names::IMPORT_INTENT_KEYSPACE
        | names::IMPORT_PATTERN_KEYSPACE
        | names::IMPORT_REMOVAL_KEYSPACE
        | names::IMPORT_DISCOVERY_KEYSPACE
        | names::OFFERED_DIRECTORY_KEYSPACE
        | names::SYNC_RECEIPT_KEYSPACE
        | names::SOURCE_INDEX_KEYSPACE
        | names::SOURCE_ID_KEYSPACE
        | names::CONNECTOR_REFERENCE_KEYSPACE
        | names::CONNECTOR_PRUNE_KEYSPACE
        | names::CONNECTOR_INDEX_KEYSPACE
        | names::CONNECTOR_SECRET_KEYSPACE
        | names::HARVEST_SOURCE_KEYSPACE
        | names::HARVEST_PROVENANCE_KEYSPACE
        | names::ID_MAPPING_KEYSPACE
        | names::SECONDARY_ID_KEYSPACE
        | names::REPOSITORY_LINK_KEYSPACE
        | names::LINK_SECRET_KEYSPACE
        | names::LINK_CONNECTOR_KEYSPACE
        | names::LINK_QUEUE_KEYSPACE
        | names::JOB_KEYSPACE
        | names::JOB_INDEX_KEYSPACE
        | names::ACTIVE_USER_KEYSPACE
        | names::DEDUP_INDEX_KEYSPACE
        | names::RUN_CRATE_KEYSPACE
        | names::RUN_LINK_KEYSPACE
        | names::RUN_PUBLISH_KEYSPACE
        | names::LOCAL_CRATE_KEYSPACE
        | names::ATTEMPT_CONTROL_KEYSPACE
        | names::LAUNCH_RECORD_KEYSPACE
        | names::JOB_CLAIM_KEYSPACE
        | names::OUTPUT_RECORD_KEYSPACE
        | names::JOB_ENTRY_KEYSPACE
        | names::FAMILY_RECORD_KEYSPACE
        | names::INPUT_PAGE_KEYSPACE
        | names::FAMILY_PENDING_KEYSPACE
        | names::FAMILY_CONFLICT_KEYSPACE
        | names::FAMILY_ALIAS_KEYSPACE
        | names::FAMILY_PROJECTION_KEYSPACE
        | names::FAMILY_OUTBOX_KEYSPACE
        | names::JOB_RESERVATION_KEYSPACE
        | names::ADMISSION_QUOTA_KEYSPACE
        | names::WITNESS_DEADLINE_KEYSPACE
        | names::DEADLINE_INDEX_KEYSPACE
        | names::PLAN_EXPLAIN_KEYSPACE
        | names::FAMILY_PRUNE_KEYSPACE
        | names::FAMILY_TOMBSTONE_KEYSPACE
        | names::ARTIFACT_TOMBSTONE_KEYSPACE
        | names::COMPUTE_DEPARTURE_KEYSPACE
        | names::JOB_STATE_KEYSPACE
        | names::ROCRATE_UPLOAD_KEYSPACE
        | names::UPLOAD_CLEANUP_KEYSPACE
        | names::STAGING_STATE_KEYSPACE
        | names::STAGING_QUEUE_KEYSPACE
        | names::STAGING_MANIFEST_KEYSPACE
        | names::BUCKET_STATS_DB
        | names::BUCKET_FREE_INDEX
        | names::API_STATE_KEYSPACE
        | names::NODE_STATE_KEYSPACE
        | names::FEDERATION_KEYSPACE
        | names::NODE_VAULT_KEYSPACE
        | names::ONBOARDING_KEYSPACE
        | names::DHT_KEYSPACE
        | names::DISTRIBUTION_FENCE_KEYSPACE
        | names::DISTRIBUTION_LIFECYCLE_KEYSPACE
        | names::DISTRIBUTION_PURGE_KEYSPACE
        | names::ROOT_RECORD_KEYSPACE
        | names::SEARCH_FEED_KEYSPACE
        | names::SEARCH_INDEX_KEYSPACE
        | names::USAGE_PREIMAGE_KEYSPACE
        | names::CAPACITY_RESERVATION_KEYSPACE
        | names::SHARE_OWNER_KEYSPACE
        | names::SHARE_EVENT_KEYSPACE
        | names::SHARE_USE_KEYSPACE
        | names::SHARE_NAME_KEYSPACE
        | git::LOCAL_OBJECTS
        | git::PENDING
        | git::STATUS
        | "dht_meta_v2"
        | policies::BULK_INTENT_KEYSPACE
        | policies::BULK_RUN_KEYSPACE
        | policies::POLICY_MUTATION_KEYSPACE => Kind::Keep,
        names::AUTOMATIONS_KEYSPACE
        | names::AUTOMATION_RUNS_KEYSPACE => {
            later(Kind::Step(later_rows::keep_private))
        }
        names::PLUGIN_WORK_KEYSPACE => later(Kind::Step(later_rows::mark_work)),
        names::WORKFLOW_RUN_KEYSPACE => later(Kind::Step(later_rows::renew_runs)),
        names::RUN_LOG_KEYSPACE => later(Kind::Step(later_rows::keep_logs)),
        // Work on the old history, answers about deleted compute jobs, parts of a download, and
        // results of workflow steps without the storage rules of what the steps had read.
        names::PROVENANCE_SPOOL_KEYSPACE
        | names::WORKFLOW_CACHE_KEYSPACE
        | names::APPLIED_SYNC_KEYSPACE
        | names::APPLIED_ORDER_KEYSPACE
        | names::LAUNCH_CLOSURE_KEYSPACE => later(Kind::Drop),
        names::AUTOMATION_INTENTS_KEYSPACE
        | names::AUTOMATION_CREATES_KEYSPACE
        | names::MATERIALIZATION_CAPTURE_KEYSPACE
        | names::CAPTURE_SEQUENCE_KEYSPACE
        | names::ADMIN_AUDIT_KEYSPACE
        | names::CHAT_TOTAL_KEYSPACE
        | names::COVERAGE_COUNT_KEYSPACE
        | names::COUNT_QUEUE_KEYSPACE
        | names::UPLOAD_RECEIPT_KEYSPACE
        | names::RECEIPT_EXPIRY_KEYSPACE
        | names::RESULT_EXPIRY_KEYSPACE
        | names::TABLE_BUCKET_KEYSPACE
        | names::TABLE_GROUP_KEYSPACE
        | names::TABLE_MARKER_KEYSPACE
        | names::TABLE_RETIREMENT_KEYSPACE
        | names::JOB_COMMIT_KEYSPACE
        | names::COMPUTE_BACKEND_KEYSPACE
        | names::EMAIL_SETTINGS_KEYSPACE
        | names::WEBHOOK_SETTINGS_KEYSPACE
        | names::OWNER_SECRETS_KEYSPACE
        | names::WATCH_OUTBOX_KEYSPACE
        | names::LINK_CHANGE_KEYSPACE
        | names::SUBMISSION_CLOSURE_KEYSPACE
        | names::NODE_SECRETS_KEYSPACE
        | names::PLUGIN_ARTIFACT_KEYSPACE
        | names::EVENT_JOURNAL_KEYSPACE
        | names::PLUGIN_OUTBOX_KEYSPACE
        | names::PLUGIN_GAPS_KEYSPACE
        | names::PLUGIN_SEEN_KEYSPACE
        | names::PLUGIN_WAITING_KEYSPACE
        | names::PLUGIN_REPLAYS_KEYSPACE
        | names::PLUGIN_RUNS_KEYSPACE
        | names::PLUGIN_QUEUE_KEYSPACE
        | names::PLUGIN_INTENTS_KEYSPACE
        | names::PLUGIN_STATE_KEYSPACE
        | names::PLUGIN_CREATES_KEYSPACE
        | names::PLUGIN_HOOKS_KEYSPACE
        | names::NFS_STATE_KEYSPACE
        | names::VFS_WATCH_KEYSPACE
        | names::WORKFLOW_KEYSPACE
        | names::WORKFLOW_VERSION_KEYSPACE
        | names::WORKFLOW_SOURCE_KEYSPACE
        | names::WORKFLOW_TOOL_KEYSPACE
        | names::WORKFLOW_TASK_KEYSPACE
        | names::RUN_EVENT_KEYSPACE
        | names::RUN_IDEMPOTENCY_KEYSPACE
        | names::WORKFLOW_CRATE_KEYSPACE
        | names::APPLETS_KEYSPACE
        | names::APPLET_HOSTS_KEYSPACE => later(Kind::Keep),
        names::LEFT_RECORD_KEYSPACE
        | names::HIDDEN_RECORD_KEYSPACE
        | names::GROUP_UPDATED_KEYSPACE
        | names::RECENT_INDEX_KEYSPACE
        | names::PATH_CLAIM_KEYSPACE
        | names::FILE_PROOF_KEYSPACE
        | names::IMPORT_COUNT_KEYSPACE
        | names::BUCKET_OVERFLOW_KEYSPACE
        | names::RUN_DELIVERY_KEYSPACE => Kind::Absent,
        _ => return None,
    })
}

/// What becomes of an entry of the node folder or of its metadata folder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Entry {
    /// A file or folder of a database, whose rows [`kind_of`] names.
    Database,
    /// The node makes it again.
    Remade,
    /// Local files of buckets, whose stored paths name this folder. The operator moves them.
    Content,
}

/// The entry `name` of the node folder, whose database is of `kind`.
pub(super) fn node_entry(name: &str, kind: DatabaseKind) -> Option<Entry> {
    match name {
        "document-sync" | "craqle" => Some(Entry::Database),
        "git" | "spool" | "query-spill" | "compute-state" | BACKUP_SOCKET => Some(Entry::Remade),
        "blobstore" => Some(Entry::Content),
        _ => kind.owns_file(name).then_some(Entry::Database),
    }
}

/// The entry `name` of the metadata folder.
pub(super) fn graph_entry(name: &str) -> Option<Entry> {
    match name {
        "store" => Some(Entry::Database),
        "search" | "profile-validation" => Some(Entry::Remade),
        _ => None,
    }
}

const SYNC_KEYSPACES: [&str; 3] = ["records", "document-sync-fanout", "document-sync-published"];
const GRAPH_KEYSPACES: &[&str] = &[
    "graphs",
    "log",
    "mutation_receipt_order_v1",
    "mutation_receipts_v1",
    "quads",
    "terms",
    "search_meta_v1",
    "search_queue_v1",
    "repair_audits_v1",
    "repair_backups_v1",
    "qv2_gosp",
    "qv2_gpos",
    "qv2_gspo",
    "qv2_meta",
    "qv2_ospg",
    "qv2_posg",
    "qv2_query_to_term",
    "qv2_spog",
    "qv2_term_to_query",
    "qv3_gosp",
    "qv3_gpos",
    "qv3_gspo",
    "qv3_meta",
    "qv3_ospg",
    "qv3_posg",
    "qv3_query_to_term",
    "qv3_spog",
    "qv3_term_to_query",
];

/// The kind of the rows in the keyspace `name` of release 3.0.0-alpha.159.
#[cfg(test)]
pub(super) fn kind_of(name: &str) -> Option<Kind> {
    kind_in(Release::Alpha159, name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::keyspaces::{KEYSPACE_CATALOG, RETIRED_KEYSPACES};

    #[test]
    fn names_every_keyspace() {
        let unnamed: Vec<_> = (KEYSPACE_CATALOG.iter().chain(RETIRED_KEYSPACES))
            .filter(|name| kind_of(name).is_none())
            .collect();
        assert!(unnamed.is_empty(), "{unnamed:?} have no kind");
        for name in ["later", "graph/later", "sync/later"] {
            assert!(kind_of(name).is_none(), "{name} has a kind");
        }
    }

    #[test]
    fn names_known_entries() {
        let entry = |name| node_entry(name, DatabaseKind::Fjall);
        assert_eq!(entry("0.jnl"), Some(Entry::Database));
        assert_eq!(entry("git"), Some(Entry::Remade));
        assert_eq!(entry("blobstore"), Some(Entry::Content));
        assert_eq!(entry("vfs-stage"), None);
        assert_eq!(entry("notes.txt"), None);
        assert_eq!(graph_entry("store"), Some(Entry::Database));
        assert_eq!(graph_entry("document-sync"), None);
    }
}
