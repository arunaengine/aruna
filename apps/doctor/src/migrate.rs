//! Re-encodes legacy rows, adds missing event size rows, seals plain secrets and moves node secrets
//! to the node vault; deletes unreadable S3 sessions, stale uploads, old job families, old topics.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::error::CliError;
use crate::explorer::ExplorerError;
use aruna_core::applet::record::{Applet, record_prefix as applet_record_prefix};
use aruna_core::credential_encryption::{CredentialEncryptionKey, open_bytes, seal_bytes};
use aruna_core::document::{DocumentOutboxRecord, DocumentTarget};
use aruna_core::federation::FederationSettings;
use aruna_core::git::{GitRecord, LOCAL_OBJECTS, StoredObject};
use aruna_core::id::NodeId;
use aruna_core::install_work::{TASK_ROW, TaskRow};
use aruna_core::keyspaces::{
    APPLIED_OPS_KEYSPACE, BLOB_CLEANUP_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE,
    BROKEN_VERSION_KEYSPACE, CONNECTOR_REFERENCE_KEYSPACE, CONNECTOR_SECRET_KEYSPACE,
    COPY_WAIT_KEYSPACE, DEADLINE_INDEX_KEYSPACE, DEDUP_INDEX_KEYSPACE, DOCUMENT_STATE_KEYSPACE,
    EVENT_JOURNAL_KEYSPACE, EVENT_LOG_KEYSPACE, EVENT_SIZE_KEYSPACE, FAMILY_ALIAS_KEYSPACE,
    FAMILY_CONFLICT_KEYSPACE, FAMILY_OUTBOX_KEYSPACE, FAMILY_PENDING_KEYSPACE,
    FAMILY_PROJECTION_KEYSPACE, FAMILY_RECORD_KEYSPACE, GIT_RECORD_KEYSPACE, ID_MAPPING_KEYSPACE,
    INPUT_PAGE_KEYSPACE, IRI_INDEX_KEYSPACE, JOB_KEYSPACE, JOB_RESERVATION_KEYSPACE,
    JOB_STATE_KEYSPACE, LAUNCH_RECORD_KEYSPACE, NODE_INFO_KEYSPACE, NODE_STATE_KEY,
    NODE_STATE_KEYSPACE, NODE_STATS_KEYSPACE, NODE_VAULT_KEYSPACE, ONBOARDING_KEYSPACE,
    PLAINTEXT_COPY_KEYSPACE, PLAN_EXPLAIN_KEYSPACE, PLUGIN_OUTBOX_KEYSPACE, PLUGIN_RUNS_KEYSPACE,
    PLUGIN_WAITING_KEYSPACE, QUARANTINE_USAGE_KEYSPACE, REALM_CONFIG_KEYSPACE,
    REFRESH_JOB_KEYSPACE, REPLICATION_JOB_KEYSPACE, REPLICATION_OBLIGATION_KEYSPACE,
    ROOT_RECORD_KEYSPACE, S3_BUCKET_KEYSPACE, S3_SESSION_KEYSPACE, SECONDARY_ID_KEYSPACE,
    SESSION_EXPIRY_KEYSPACE, SESSION_OWNER_KEYSPACE, SOURCE_INDEX_KEYSPACE, STAGING_STATE_KEYSPACE,
    SYNC_OUTBOX_KEYSPACE, SYNC_QUARANTINE_KEYSPACE, UPLOAD_KEYSPACE, UPLOAD_PART_KEYSPACE,
    USAGE_STATS_KEYSPACE, USER_SESSION_KEYSPACE, WITNESS_DEADLINE_KEYSPACE,
};
use aruna_core::node::vault::NodeVaultKey;
use aruna_core::onboarding::OnboardingPhase;
use aruna_core::plugin_installs::PluginInstall;
use aruna_core::plugin_runs::{
    ForwardRow, JOURNAL_ROW, PENDING_ROW, PluginRun, RUN_ROW, SourceEvent,
};
use aruna_core::plugins::PublishedPlugin;
use aruna_core::realm_vault::RealmVaultRecord;
use aruna_core::secrets::SecretRecord;
use aruna_core::structs::execution::email::RealmEmailProfile;
use aruna_core::structs::execution::harvest::HarvestSource;
use aruna_core::structs::execution::job::family::{
    ExecutionOutputRecord, ExecutionReceipt, ExecutionUpdate, JobCancelRecord, JobFamilyRecord,
    JobRecordEnvelope, LaunchIntent, LogicalJobSpec, PhysicalExecutionResult,
    PhysicalExecutionState, ResultMessage, SubmissionClaim, SubmissionId, WitnessBudgetRecord,
};
use aruna_core::structs::execution::job::record_rows::{
    ConflictRecord, PendingNeed, PendingRecord,
};
use aruna_core::structs::execution::source_connector::{SourceConnector, SourceConnectorSecret};
use aruna_core::structs::execution::workflow::WorkflowRecord;
use aruna_core::structs::execution::workflow_run::{WorkflowRunRecord, WorkflowTaskRecord};
use aruna_core::structs::identity::admin_audit::AdminAuditRecord;
use aruna_core::structs::identity::features::{Feature, FeatureMode};
use aruna_core::structs::identity::node_state::{PersistedNodeState, PersistedNodeStatus};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, ReplicaQuota};
use aruna_core::structs::identity::user::session::UserSession;
use aruna_core::structs::persistent_id::{LegacyMapping, PersistentIdMapping};
use aruna_core::structs::placement::compute_config::{CATCH_UP_MS, IDLE_AFTER_MS};
use aruna_core::structs::placement::policy::attachment::{
    BULK_INTENT_KEYSPACE, POLICY_MUTATION_KEYSPACE, PolicyIntent, PolicyMutationRecord,
};
use aruna_core::structs::storage::backend_import::WriteIntent;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::mirror_repair::SyncMirrorRecord;
use aruna_core::structs::storage::node_info::NodeInfoDocument;
use aruna_core::structs::storage::replication_queue::LiveObligationRecord;
use aruna_core::structs::sync_quarantine::QUARANTINE_USAGE_KEY;
use aruna_core::task::PersistedTaskTimer;
use aruna_ops_work::plugins::decide::WaitingRow;
use aruna_storage::storage::sealing::{SEALED_KEYSPACES, row_aad};
use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase, OptimisticTxKeyspace, Readable};
use layouts::{CONNECTOR, HEAD_LAYOUTS, OBLIGATION, padded, padded_any};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use session_refs::Layout;
use std::collections::BTreeMap;
use std::path::Path;
use ulid::Ulid;

mod attempts;
mod buckets;
mod compute;
pub(crate) mod cursor_repair;
mod families;
mod federation;
pub(crate) mod floor_repair;
mod git;
mod history;
mod info_topics;
mod installs;
mod jobs;
mod layout_three;
mod layouts;
mod mappings;
pub(crate) mod node_layout;
mod onboarding;
mod pages;
mod plugin_events;
mod prune_index;
mod quarantine;
mod recipes;
mod removals;
mod session_refs;
mod sessions;
mod sizes;
mod staging;
mod sync_ops;
mod tombstones;
pub(crate) mod topic_purge;
mod trailing;
mod uploads;
mod user_sessions;
mod vault;
mod versions;
mod walk_cursor;

#[derive(Debug, Serialize)]
pub struct MigrateOutput {
    pub database_path: String,
    /// The document sync store the run migrated; `None` when the default folder held none, so the
    /// steps of that store did not run. Name it with `--sync-path` when it lies elsewhere.
    pub sync_path: Option<String>,
    /// The storage layout number before the run; `None` for data from before layout numbers.
    pub layout_before: Option<u32>,
    /// The layout number after the run: this release's, or the old one when rows stayed unknown
    /// or secrets stayed unopened.
    pub layout_after: Option<u32>,
    pub records_scanned: usize,
    pub records_rewritten: usize,
    pub pending_scanned: usize,
    pub pending_rewritten: usize,
    pub conflicts_scanned: usize,
    pub conflicts_rewritten: usize,
    /// Job families with a spec stored in layout 1, before the submitter's session, or a spec or
    /// launch of the alpha.134 layout or one that cannot be told apart from it. Their digests
    /// cannot be rewritten, so each family and its runs are deleted.
    pub old_families_deleted: usize,
    /// Rows of those families and of their local job and execution records, by keyspace, with the
    /// layout 1 input pages no family here names, such as an ingress keeps for a holder.
    pub old_runs_deleted: BTreeMap<String, usize>,
    /// Run crate documents of the deleted runs; the documents and their status rows stay.
    pub run_crates_kept: usize,
    /// Deleted families with records that keep a finished prune tombstone and their aliases, so
    /// the submitter reads "pruned" until the tombstone expires.
    pub families_tombstoned: usize,
    /// Attempts on outside executors whose jobs went with their families while they may still have
    /// run or owed a cleanup; nothing adopts them. Without `--abandon-attempts` they stop the run
    /// before it changes anything.
    pub abandoned_attempts: Vec<String>,
    /// Derived projection rows dropped. The reader rebuilds a missing one from
    /// the immutable records, so clearing them needs no re-encode.
    pub projections_cleared: usize,
    pub realm_configs_scanned: usize,
    pub realm_configs_rewritten: usize,
    /// Realm config reducer states, and those that gained the node history entries of nodes
    /// added before the history was kept.
    pub node_histories_scanned: usize,
    pub node_histories_rewritten: usize,
    /// Quarantined node info upserts this version reads: all leave the quarantine, and those
    /// newer than the stored document are applied.
    pub quarantined_infos_scanned: usize,
    pub node_infos_recovered: usize,
    pub quarantine_rows_cleared: usize,
    pub secrets_scanned: usize,
    pub secrets_sealed: usize,
    /// Secret rows left unchanged because they could not be read, as `keyspace/key: reason`.
    /// Any such row makes the command fail after it prints this output.
    pub secrets_skipped: Vec<String>,
    /// Source connector and group backend secrets moved into the node vault.
    pub vault_scanned: usize,
    pub vault_moved: usize,
    pub mappings_scanned: usize,
    pub mappings_rewritten: usize,
    /// Queued document publishes; those carrying a legacy mapping are rewritten.
    pub outbox_scanned: usize,
    pub outbox_rewritten: usize,
    /// Identifier index rows written or removed so the index matches the mappings.
    pub identifier_index_written: usize,
    pub identifier_index_removed: usize,
    /// Local job records; every job gains an empty submitter's session, export jobs gain empty
    /// repository fields, and session references without a display name or linked login empty ones.
    pub jobs_scanned: usize,
    pub jobs_rewritten: usize,
    /// Dedup rows whose plan digest follows a rewritten job.
    pub job_dedup_scanned: usize,
    pub job_dedup_rewritten: usize,
    /// Checkpoints of RO-Crate import and export jobs.
    pub checkpoints_scanned: usize,
    pub checkpoints_rewritten: usize,
    /// Git records from before packs moved into Fjall or objects named a global id, stored and
    /// queued for publishing.
    pub git_records_scanned: usize,
    pub git_records_rewritten: usize,
    pub git_outbox_rewritten: usize,
    /// Queued realm config node removals of this node from before the publisher cutoffs.
    pub outbox_removals_rewritten: usize,
    /// Queued plugin install writes of this node from before the install's later fields.
    pub outbox_installs_rewritten: usize,
    /// Stored plugin events, forward, waiting and run rows from before events named an actor.
    pub plugin_events_rewritten: usize,
    /// Size rows written for logged metadata events that had none.
    pub event_sizes_written: usize,
    /// S3 sessions in an older format are deleted; their holders mint new ones.
    pub sessions_scanned: usize,
    pub sessions_deleted: usize,
    /// Multipart uploads of an older layout or under another id are deleted, and so are parts of
    /// absent uploads or of an older layout. Rows of no known layout stay and are listed as
    /// unknown, and so do the parts of such an upload.
    pub uploads_scanned: usize,
    pub uploads_deleted: usize,
    pub upload_parts_deleted: usize,
    /// Stored blobs of deleted parts, queued for the cleanup drain.
    pub upload_blobs_queued: usize,
    /// Blob versions from before materialized versions named their encoding class, or before
    /// versions carried their distributed bucket fields and source digests.
    pub versions_scanned: usize,
    pub versions_rewritten: usize,
    /// Index rows written for reference versions bound to a connector that had none.
    pub connector_references_written: usize,
    /// Source root records written for the bindings stored compact.
    pub source_roots_written: usize,
    /// Bucket records from before buckets carried a compression setting or a distribution.
    pub buckets_scanned: usize,
    pub buckets_rewritten: usize,
    /// Ops of the former node info topics, which held a heartbeat every minute.
    pub info_ops_deleted: usize,
    /// Queued node info publishes; each node publishes its info again on start.
    pub info_outbox_deleted: usize,
    pub info_quarantine_deleted: usize,
    /// Applied and fan-out sync cursors of the former node info topics.
    pub info_cursors_deleted: usize,
    /// Login sessions from before a session named the linked login it came through.
    pub user_sessions_scanned: usize,
    pub user_sessions_rewritten: usize,
    /// Job families the family prune index did not name, as alpha.159 wrote no index rows;
    /// each is scheduled one job retention after the migration.
    pub families_scheduled: usize,
    /// Finished staging checkpoints from before the directory queue; unfinished ones are
    /// deleted, so their job walks its source again, and count as `staging_job_state` below.
    pub staging_checkpoints_rewritten: usize,
    /// Rows rewritten by keyspace whose shape gained trailing fields with distributed buckets,
    /// or that moved with their replication job.
    pub relaid_rows: BTreeMap<&'static str, usize>,
    /// Rows deleted by keyspace: refresh jobs and IRI index rows in a replaced key layout,
    /// replication jobs moved to their new key with their key waits and plaintext requests,
    /// and unfinished staging checkpoints.
    pub stale_rows_deleted: BTreeMap<&'static str, usize>,
    /// Admin audit rows from before the secret they are about, which gain none.
    pub audit_rows_scanned: usize,
    pub audit_rows_rewritten: usize,
    /// Harvest sources from before the last started job, which gain none.
    pub harvest_sources_scanned: usize,
    pub harvest_sources_rewritten: usize,
    /// Pending sync mirror repairs from before the rollback flag, which gain `false`.
    pub mirror_repairs_scanned: usize,
    pub mirror_repairs_rewritten: usize,
    /// Queued document publishes from before the incarnation, which gain none.
    pub outbox_incarnations_scanned: usize,
    pub outbox_incarnations_rewritten: usize,
    /// Persisted timers from before the admission, which gain no admission.
    pub timers_scanned: usize,
    pub timers_rewritten: usize,
    /// Workflow tasks from before `command`, `image` and `image_digest`, which gain empty ones.
    pub workflow_tasks_scanned: usize,
    pub workflow_tasks_rewritten: usize,
    /// Workflows from before `automation_id`, which gain none.
    pub workflows_scanned: usize,
    pub workflows_rewritten: usize,
    /// Workflow runs from before the run's session (layout 1) or before trailing secret, pin,
    /// limit, automation and applet fields; their read grants gain an empty session too.
    pub workflow_runs_scanned: usize,
    pub workflow_runs_rewritten: usize,
    /// Applet records from before `automations` and `active_runs`.
    pub applets_scanned: usize,
    pub applets_rewritten: usize,
    /// Backend import write intents from before `condition` and `refused`.
    pub import_intents_scanned: usize,
    pub import_intents_rewritten: usize,
    /// Plugin task rows whose request holds input grants from before the session, which gain none.
    pub task_rows_scanned: usize,
    pub task_rows_rewritten: usize,
    /// Plugin recipe tasks dispatched or sent before an upgrade from before layout 2, whose job
    /// families that upgrade deletes; each settles as unknown, so its install can start others.
    pub tasks_settled: usize,
    /// Onboarding secrets read, and the expiry index rows written for those that had none.
    pub onboarding_secrets_scanned: usize,
    pub expiry_rows_written: usize,
    /// Owner rows written for the versions that name a stored multipart summary, and the
    /// summaries no version names, which stay unchanged.
    pub multipart_owners_written: usize,
    pub ownerless_summaries: usize,
    /// Rows of those keyspaces that match no known shape, left unchanged, as
    /// `keyspace/key: reason`. Any such row makes the command fail after it prints this output.
    pub unknown_rows: Vec<String>,
}

/// Non-zero counts by keyspace; a keyspace listed twice adds up.
fn counts(rows: impl Iterator<Item = (&'static str, usize)>) -> BTreeMap<&'static str, usize> {
    let mut counts = BTreeMap::new();
    for (name, count) in rows.filter(|(_, count)| *count > 0) {
        *counts.entry(name).or_default() += count;
    }
    counts
}

/// Migrates the stopped node's stores. `abandon` lets the run leave attempts on outside executors
/// behind, which it otherwise refuses before any change.
pub async fn migrate(
    database_path: String,
    sync_path: Option<String>,
    abandon: bool,
) -> Result<(), CliError> {
    let output = tokio::task::spawn_blocking({
        let database_path = database_path.clone();
        move || migrate_stores(&database_path, sync_path.as_deref().map(Path::new), abandon)
    })
    .await
    .map_err(std::io::Error::other)?
    .map_err(|error| match error {
        // A row the run cannot read stops it before the layout number is written.
        ExplorerError::Decode(_) => CliError::MigrateFailed(error),
        error => CliError::from(error),
    })?;

    println!("{}", serde_json::to_string_pretty(&output)?);
    check_output(&output)
}

/// Fails a run that left rows of no known shape or secrets it could not open.
fn check_output(output: &MigrateOutput) -> Result<(), CliError> {
    if !output.unknown_rows.is_empty() {
        return Err(CliError::UnknownRows(output.unknown_rows.len()));
    }
    if !output.secrets_skipped.is_empty() {
        return Err(CliError::SkippedSecrets(output.secrets_skipped.len()));
    }
    Ok(())
}

/// Migrates the node database at `database_path` and its document sync store, which is
/// `<database_path>/document-sync` unless `named` names another folder. Rows without a node
/// identity or a layout number are refused first, as the node refuses them.
fn migrate_stores(
    database_path: &str,
    named: Option<&Path>,
    abandon: bool,
) -> Result<MigrateOutput, ExplorerError> {
    let db = OptimisticTxDatabase::builder(Path::new(database_path))
        .cache_size(aruna_core::persistence::CACHE_BYTES)
        .open()?;
    node_layout::refuse_unidentified(&db)?;
    run_steps(db, database_path, named, abandon)
}

/// Runs every step on the open node database `db` at `database_path` and on its sync store.
fn run_steps(
    db: OptimisticTxDatabase,
    database_path: &str,
    named: Option<&Path>,
    abandon: bool,
) -> Result<MigrateOutput, ExplorerError> {
    let layout_before = node_layout::stored_layout(&db)?;
    node_layout::refuse_newer(layout_before)?;
    let sync_path = named.map_or_else(
        || Path::new(database_path).join("document-sync"),
        Path::to_path_buf,
    );
    let sync_storage = sync_store(&sync_path, named.is_some(), sync_ran(&db)?)?;
    let found_sync = sync_storage
        .as_ref()
        .map(|_| sync_path.display().to_string());
    // The checks that may refuse the run only look keyspaces up, so a refused run creates none.
    let applied = existing(&db, APPLIED_OPS_KEYSPACE)?;
    sync_ops::unread_ops(&db, sync_storage.as_ref(), applied.as_ref())?;
    // Old families are read before any write, so an unreadable one stops the run unchanged.
    let mut evidence = families::Evidence::default();
    let specs = [
        (
            FAMILY_RECORD_KEYSPACE,
            families::scan::<JobRecordEnvelope>(&db, FAMILY_RECORD_KEYSPACE, &mut evidence)?,
        ),
        (
            FAMILY_PENDING_KEYSPACE,
            families::scan::<PendingRecord>(&db, FAMILY_PENDING_KEYSPACE, &mut evidence)?,
        ),
        (
            FAMILY_CONFLICT_KEYSPACE,
            families::scan::<ConflictRecord>(&db, FAMILY_CONFLICT_KEYSPACE, &mut evidence)?,
        ),
    ];
    let mut removal = families::old_families(&specs, &evidence)?;
    // Family keyspaces with the byte offset of the family in their keys.
    for (name, offset) in [
        (FAMILY_RECORD_KEYSPACE, 0),
        (FAMILY_PENDING_KEYSPACE, 0),
        (FAMILY_CONFLICT_KEYSPACE, 0),
        (FAMILY_OUTBOX_KEYSPACE, 0),
        (FAMILY_ALIAS_KEYSPACE, 16),
        (WITNESS_DEADLINE_KEYSPACE, 8),
        (DEADLINE_INDEX_KEYSPACE, 0),
        (PLAN_EXPLAIN_KEYSPACE, 0),
    ] {
        removal.family_rows(&db, name, offset)?;
    }
    // An attempt on an outside executor runs on without its node. Once its job goes nothing
    // adopts or cleans it up, so it stops the run before any write unless it is left behind.
    let abandoned_attempts = attempts::left_behind(&db, &removal)?;
    if !abandon && !abandoned_attempts.is_empty() {
        return Err(attempts::refusal(&abandoned_attempts));
    }
    let record_rows = db.keyspace(FAMILY_RECORD_KEYSPACE, KeyspaceCreateOptions::default)?;
    let pending_rows = db.keyspace(FAMILY_PENDING_KEYSPACE, KeyspaceCreateOptions::default)?;
    let conflict_rows = db.keyspace(FAMILY_CONFLICT_KEYSPACE, KeyspaceCreateOptions::default)?;
    let cache_rows = db.keyspace(FAMILY_PROJECTION_KEYSPACE, KeyspaceCreateOptions::default)?;
    let config_rows = db.keyspace(REALM_CONFIG_KEYSPACE, KeyspaceCreateOptions::default)?;
    let mapping_rows = db.keyspace(ID_MAPPING_KEYSPACE, KeyspaceCreateOptions::default)?;
    let outbox_rows = db.keyspace(SYNC_OUTBOX_KEYSPACE, KeyspaceCreateOptions::default)?;
    let journal_rows = db.keyspace(EVENT_JOURNAL_KEYSPACE, KeyspaceCreateOptions::default)?;
    let forward_rows = db.keyspace(PLUGIN_OUTBOX_KEYSPACE, KeyspaceCreateOptions::default)?;
    let waiting_rows = db.keyspace(PLUGIN_WAITING_KEYSPACE, KeyspaceCreateOptions::default)?;
    let run_rows = db.keyspace(PLUGIN_RUNS_KEYSPACE, KeyspaceCreateOptions::default)?;
    let index_rows = db.keyspace(SECONDARY_ID_KEYSPACE, KeyspaceCreateOptions::default)?;
    let job_rows = db.keyspace(JOB_KEYSPACE, KeyspaceCreateOptions::default)?;
    let git_rows = db.keyspace(GIT_RECORD_KEYSPACE, KeyspaceCreateOptions::default)?;
    let event_rows = db.keyspace(EVENT_LOG_KEYSPACE, KeyspaceCreateOptions::default)?;
    let size_rows = db.keyspace(EVENT_SIZE_KEYSPACE, KeyspaceCreateOptions::default)?;
    let state_rows = db.keyspace(JOB_STATE_KEYSPACE, KeyspaceCreateOptions::default)?;
    let session_rows = db.keyspace(S3_SESSION_KEYSPACE, KeyspaceCreateOptions::default)?;
    let expiry_rows = db.keyspace(SESSION_EXPIRY_KEYSPACE, KeyspaceCreateOptions::default)?;
    let owner_rows = db.keyspace(SESSION_OWNER_KEYSPACE, KeyspaceCreateOptions::default)?;
    let upload_rows = db.keyspace(UPLOAD_KEYSPACE, KeyspaceCreateOptions::default)?;
    let part_rows = db.keyspace(UPLOAD_PART_KEYSPACE, KeyspaceCreateOptions::default)?;
    let cleanup_rows = db.keyspace(BLOB_CLEANUP_KEYSPACE, KeyspaceCreateOptions::default)?;
    let head_rows = db.keyspace(BLOB_HEAD_KEYSPACE, KeyspaceCreateOptions::default)?;
    let version_rows = db.keyspace(BLOB_VERSIONS_KEYSPACE, KeyspaceCreateOptions::default)?;
    let bucket_rows = db.keyspace(S3_BUCKET_KEYSPACE, KeyspaceCreateOptions::default)?;
    let applied_rows = db.keyspace(APPLIED_OPS_KEYSPACE, KeyspaceCreateOptions::default)?;
    let quarantine_rows = db.keyspace(SYNC_QUARANTINE_KEYSPACE, KeyspaceCreateOptions::default)?;
    let usage_rows = db.keyspace(QUARANTINE_USAGE_KEYSPACE, KeyspaceCreateOptions::default)?;
    let login_rows = db.keyspace(USER_SESSION_KEYSPACE, KeyspaceCreateOptions::default)?;
    let dedup_rows = db.keyspace(DEDUP_INDEX_KEYSPACE, KeyspaceCreateOptions::default)?;
    let mutation_rows = db.keyspace(POLICY_MUTATION_KEYSPACE, KeyspaceCreateOptions::default)?;
    let intent_rows = db.keyspace(BULK_INTENT_KEYSPACE, KeyspaceCreateOptions::default)?;
    let node_rows = db.keyspace(NODE_INFO_KEYSPACE, KeyspaceCreateOptions::default)?;
    let explain_rows = db.keyspace(PLAN_EXPLAIN_KEYSPACE, KeyspaceCreateOptions::default)?;
    let launch_rows = db.keyspace(LAUNCH_RECORD_KEYSPACE, KeyspaceCreateOptions::default)?;
    let reservation_rows = db.keyspace(JOB_RESERVATION_KEYSPACE, KeyspaceCreateOptions::default)?;
    let connector_rows = db.keyspace(SOURCE_INDEX_KEYSPACE, KeyspaceCreateOptions::default)?;
    let obligation_rows = db.keyspace(
        REPLICATION_OBLIGATION_KEYSPACE,
        KeyspaceCreateOptions::default,
    )?;
    let broken_rows = db.keyspace(BROKEN_VERSION_KEYSPACE, KeyspaceCreateOptions::default)?;
    let replication_rows = db.keyspace(REPLICATION_JOB_KEYSPACE, KeyspaceCreateOptions::default)?;
    let refresh_rows = db.keyspace(REFRESH_JOB_KEYSPACE, KeyspaceCreateOptions::default)?;
    let wait_rows = db.keyspace(COPY_WAIT_KEYSPACE, KeyspaceCreateOptions::default)?;
    let consent_rows = db.keyspace(PLAINTEXT_COPY_KEYSPACE, KeyspaceCreateOptions::default)?;
    let iri_rows = db.keyspace(IRI_INDEX_KEYSPACE, KeyspaceCreateOptions::default)?;
    let stats_rows = db.keyspace(USAGE_STATS_KEYSPACE, KeyspaceCreateOptions::default)?;
    let staging_rows = db.keyspace(STAGING_STATE_KEYSPACE, KeyspaceCreateOptions::default)?;
    let object_rows = db.keyspace(LOCAL_OBJECTS, KeyspaceCreateOptions::default)?;
    let reference_rows =
        db.keyspace(CONNECTOR_REFERENCE_KEYSPACE, KeyspaceCreateOptions::default)?;
    let root_rows = db.keyspace(ROOT_RECORD_KEYSPACE, KeyspaceCreateOptions::default)?;
    let snapshot_rows = db.keyspace(NODE_STATS_KEYSPACE, KeyspaceCreateOptions::default)?;
    let audit_rows = db.keyspace(trailing::AUDIT.0, KeyspaceCreateOptions::default)?;
    let harvest_rows = db.keyspace(trailing::HARVEST.0, KeyspaceCreateOptions::default)?;
    let mirror_rows = db.keyspace(trailing::MIRROR.0, KeyspaceCreateOptions::default)?;
    let timer_rows = db.keyspace(trailing::TIMERS.0, KeyspaceCreateOptions::default)?;
    let workflow_task_rows =
        db.keyspace(trailing::WORKFLOW_TASKS.0, KeyspaceCreateOptions::default)?;
    let workflow_rows = db.keyspace(trailing::WORKFLOWS.0, KeyspaceCreateOptions::default)?;
    let workflow_run_rows =
        db.keyspace(trailing::WORKFLOW_RUNS.0, KeyspaceCreateOptions::default)?;
    let applet_rows = db.keyspace(trailing::APPLETS.0, KeyspaceCreateOptions::default)?;
    let import_intent_rows =
        db.keyspace(trailing::IMPORT_INTENTS.0, KeyspaceCreateOptions::default)?;
    let work_rows = db.keyspace(trailing::TASKS.0, KeyspaceCreateOptions::default)?;
    let onboarding_rows = db.keyspace(ONBOARDING_KEYSPACE, KeyspaceCreateOptions::default)?;
    let document_rows = db.keyspace(DOCUMENT_STATE_KEYSPACE, KeyspaceCreateOptions::default)?;

    // Queued publishes gain their incarnation first, so every outbox step below reads them.
    let mut unknown_rows = Vec::new();
    let mut outbox_unknown = Vec::new();
    let incarnations = trailing::missing_fields::<DocumentOutboxRecord>(
        &db,
        &outbox_rows,
        trailing::OUTBOX,
        &mut outbox_unknown,
    )?;
    let records = removal.rewrites::<JobRecordEnvelope, LegacyEnvelope>(
        &db,
        &record_rows,
        FAMILY_RECORD_KEYSPACE,
    )?;
    // Pages go with the families that alone name them, as a runtime prune walks their manifests.
    if let Some(removed) = removal.rows.get(FAMILY_RECORD_KEYSPACE) {
        let owned = pages::owned_pages(&db, &record_rows, removed, &records.rows)?;
        if !owned.is_empty() {
            let rows = removal.rows.entry(INPUT_PAGE_KEYSPACE.to_string());
            rows.or_default().extend(owned);
        }
    }
    let removed_pages = removal.rows.get(INPUT_PAGE_KEYSPACE);
    let stale = pages::stale_pages(&db, removed_pages, &mut unknown_rows)?;
    if !stale.is_empty() {
        let rows = removal.rows.entry(INPUT_PAGE_KEYSPACE.to_string());
        rows.or_default().extend(stale);
    }
    let pending = removal.rewrites::<PendingRecord, LegacyPending>(
        &db,
        &pending_rows,
        FAMILY_PENDING_KEYSPACE,
    )?;
    let conflicts = removal.rewrites::<ConflictRecord, LegacyConflict>(
        &db,
        &conflict_rows,
        FAMILY_CONFLICT_KEYSPACE,
    )?;
    let projections = keys(&db, &cache_rows)?;
    let configs = realm_configs(&db, &config_rows)?;
    let histories = history::legacy_states(&db, &document_rows)?;
    let expiries = onboarding::expiry_rows(&db, &onboarding_rows, &mut unknown_rows)?;
    let mappings =
        rewrites::<PersistentIdMapping, LegacyMapping>(&db, &mapping_rows, ID_MAPPING_KEYSPACE)?;
    let mapping =
        |target: &DocumentTarget| matches!(target, DocumentTarget::PersistentIdMapping { .. });
    let outbox = mappings::outbox_rows(
        &db,
        &outbox_rows,
        SYNC_OUTBOX_KEYSPACE,
        (mapping, rewritten::<PersistentIdMapping, LegacyMapping>),
    )?;
    let removals = removals::removal_rows(&db, &outbox_rows, SYNC_OUTBOX_KEYSPACE)?;
    let install_writes = installs::outbox_rows(&db, &outbox_rows, SYNC_OUTBOX_KEYSPACE)?;
    let journal_kinds = (EVENT_JOURNAL_KEYSPACE, &[JOURNAL_ROW, PENDING_ROW][..]);
    let journal_events =
        plugin_events::event_rows::<SourceEvent>(&db, &journal_rows, journal_kinds)?;
    let forward_kinds = (PLUGIN_OUTBOX_KEYSPACE, &[][..]);
    let forward_events =
        plugin_events::event_rows::<ForwardRow>(&db, &forward_rows, forward_kinds)?;
    let waiting_kinds = (PLUGIN_WAITING_KEYSPACE, &[][..]);
    let waiting_events =
        plugin_events::event_rows::<WaitingRow>(&db, &waiting_rows, waiting_kinds)?;
    let run_kinds = (PLUGIN_RUNS_KEYSPACE, &[RUN_ROW][..]);
    let run_events = plugin_events::event_rows::<PluginRun>(&db, &run_rows, run_kinds)?;
    let git_records = rewrite_rows(&db, &git_rows, GIT_RECORD_KEYSPACE, git_record)?;
    let sizes = sizes::missing_sizes(&db, &event_rows, &size_rows)?;
    let stale = sessions::stale_sessions(&db, &session_rows, &expiry_rows, &owner_rows)?;
    let unnumbered = layout_before.is_none();
    let old_uploads =
        uploads::stale_uploads(&db, &upload_rows, &part_rows, unnumbered, &mut unknown_rows)?;
    let compact = versions::compact_rows(&db, &version_rows, BLOB_VERSIONS_KEYSPACE)?;
    let (versions, roots, deleted_versions) = (compact.rewrites, compact.roots, compact.deleted);
    let references =
        versions::reference_rows(&db, &versions.rows, &reference_rows, BLOB_VERSIONS_KEYSPACE)?;
    let buckets = rewrite_rows(&db, &bucket_rows, S3_BUCKET_KEYSPACE, |value| {
        relaid::<BucketInfo, buckets::LegacyBucket>(value, buckets::LAYOUT)
    })?;
    let info = info_topics::info_cleanup(
        &db,
        sync_storage.as_ref(),
        info_topics::InfoRows {
            applied: &applied_rows,
            quarantine: &quarantine_rows,
            usage: &usage_rows,
            outbox: &outbox_rows,
        },
    )?;
    // Release the sync store handle before any topic purge reopens it with its larger cache.
    drop(sync_storage);
    let logins = rewrites::<UserSession, user_sessions::LegacySession>(
        &db,
        &login_rows,
        USER_SESSION_KEYSPACE,
    )?;
    let record = |target: &DocumentTarget| matches!(target, DocumentTarget::GitRecord { .. });
    let git_outbox = mappings::outbox_rows(
        &db,
        &outbox_rows,
        SYNC_OUTBOX_KEYSPACE,
        (record, git_record),
    )?;
    let index = mappings::index_rebuild(
        &db,
        &mapping_rows,
        &mappings.rows,
        &index_rows,
        ID_MAPPING_KEYSPACE,
    )?;
    let identities = staging::identities(&db, &bucket_rows, &buckets.rows, S3_BUCKET_KEYSPACE)?;
    let mut jobs = jobs::job_rows(&db, &job_rows, JOB_KEYSPACE, &identities)?;
    removal.job_rows(&db, &job_rows, &jobs.rows)?;
    let dedup = jobs::dedup_rows(&db, &dedup_rows, &jobs.rows, DEDUP_INDEX_KEYSPACE)?;
    let kinds = jobs::checkpoint_kinds(&db, &job_rows, &jobs.rows, JOB_KEYSPACE)?;
    jobs.rows
        .retain(|(key, _)| !removal.holds(JOB_KEYSPACE, key));
    let checkpoints = jobs::checkpoint_rows(&db, &state_rows, &kinds, JOB_STATE_KEYSPACE)?;
    let staged = staging::checkpoint_rows(&db, &staging_rows, STAGING_STATE_KEYSPACE)?;
    let mut relaid_rows = vec![
        padded_any::<PolicyMutationRecord>(
            &db,
            &mutation_rows,
            POLICY_MUTATION_KEYSPACE,
            &HEAD_LAYOUTS,
        )?,
        padded_any::<PolicyIntent>(&db, &intent_rows, BULK_INTENT_KEYSPACE, &HEAD_LAYOUTS)?,
        node_documents(&db, &node_rows)?,
        padded::<SourceConnector>(&db, &connector_rows, SOURCE_INDEX_KEYSPACE, CONNECTOR)?,
        padded::<LiveObligationRecord>(
            &db,
            &obligation_rows,
            REPLICATION_OBLIGATION_KEYSPACE,
            OBLIGATION,
        )?,
        (
            &broken_rows,
            BROKEN_VERSION_KEYSPACE,
            rewrite_rows(
                &db,
                &broken_rows,
                BROKEN_VERSION_KEYSPACE,
                versions::broken_version,
            )?
            .rows,
        ),
        padded::<StoredObject>(&db, &object_rows, LOCAL_OBJECTS, git::LAYOUT)?,
        layouts::snapshot_rows(&db, &snapshot_rows)?,
    ];
    let (replication, renamed) =
        layouts::replication_jobs(&db, &replication_rows, REPLICATION_JOB_KEYSPACE)?;
    relaid_rows.push((
        &replication_rows,
        REPLICATION_JOB_KEYSPACE,
        replication.rows,
    ));
    // Key waits and plaintext requests name their job by key, so they move in the same commit.
    let waits = layouts::job_rows(&db, &wait_rows, layouts::WAITS, &renamed)?;
    let consents = layouts::job_rows(&db, &consent_rows, layouts::CONSENTS, &renamed)?;
    relaid_rows.push((&wait_rows, COPY_WAIT_KEYSPACE, waits.rows));
    relaid_rows.push((&consent_rows, PLAINTEXT_COPY_KEYSPACE, consents.rows));
    let announced = layouts::cleanup_rows(&db, &cleanup_rows)?.rows;
    relaid_rows.push((&cleanup_rows, BLOB_CLEANUP_KEYSPACE, announced));
    let old_compute_outbox = compute::old_outbox(&db, &outbox_rows)?;
    let stale_rows: [layouts::KeyspaceRows<Vec<u8>>; 12] = [
        (
            &reservation_rows,
            JOB_RESERVATION_KEYSPACE,
            compute::old_rows(&db, &reservation_rows, compute::old_reservation)?,
        ),
        (
            &launch_rows,
            LAUNCH_RECORD_KEYSPACE,
            compute::old_rows(&db, &launch_rows, compute::old_launch)?,
        ),
        (
            &node_rows,
            NODE_INFO_KEYSPACE,
            compute::old_rows(&db, &node_rows, compute::old_document)?,
        ),
        (
            &explain_rows,
            PLAN_EXPLAIN_KEYSPACE,
            compute::old_rows(&db, &explain_rows, compute::old_explain)?,
        ),
        (&outbox_rows, SYNC_OUTBOX_KEYSPACE, old_compute_outbox),
        (
            &refresh_rows,
            REFRESH_JOB_KEYSPACE,
            layouts::old_refreshes(&db, &refresh_rows)?,
        ),
        (
            &iri_rows,
            IRI_INDEX_KEYSPACE,
            layouts::old_iri_rows(&db, &iri_rows)?,
        ),
        (
            &replication_rows,
            REPLICATION_JOB_KEYSPACE,
            replication.removed,
        ),
        (&staging_rows, STAGING_STATE_KEYSPACE, staged.restarted),
        (&wait_rows, COPY_WAIT_KEYSPACE, waits.removed),
        (&consent_rows, PLAINTEXT_COPY_KEYSPACE, consents.removed),
        (
            &stats_rows,
            USAGE_STATS_KEYSPACE,
            layouts::rebuild_progress(&db, &stats_rows)?,
        ),
    ];
    // Outbox rows rewritten or dropped by later migrators are known shapes, not unknown rows.
    let handled_outbox: std::collections::BTreeSet<String> = [
        outbox
            .rows
            .iter()
            .map(|(key, _)| key.as_slice())
            .collect::<Vec<_>>(),
        git_outbox
            .rows
            .iter()
            .map(|(key, _)| key.as_slice())
            .collect(),
        removals
            .rows
            .iter()
            .map(|(key, _)| key.as_slice())
            .collect(),
        install_writes
            .rows
            .iter()
            .map(|(key, _)| key.as_slice())
            .collect(),
        info.outbox.iter().map(Vec::as_slice).collect(),
        stale_rows
            .iter()
            .filter(|(_, space, _)| *space == SYNC_OUTBOX_KEYSPACE)
            .flat_map(|(_, _, keys)| keys.iter().map(Vec::as_slice))
            .collect(),
    ]
    .into_iter()
    .flatten()
    .map(|key| row_note(SYNC_OUTBOX_KEYSPACE, key, "matches no known shape"))
    .collect();
    unknown_rows.extend(
        outbox_unknown
            .into_iter()
            .filter(|note| !handled_outbox.contains(note)),
    );
    let relaid_infos = (relaid_rows.iter())
        .find(|(_, space, _)| *space == NODE_INFO_KEYSPACE)
        .map_or(&[][..], |(_, _, rows)| &rows[..]);
    let old_infos = (stale_rows.iter())
        .find(|(_, space, _)| *space == NODE_INFO_KEYSPACE)
        .map_or(&[][..], |(_, _, keys)| &keys[..]);
    let state = node_state(&db)?;
    let infos = quarantine::recovered_infos(
        &db,
        state.as_ref().map(|state| state.realm_id),
        quarantine::InfoStores {
            quarantine: &quarantine_rows,
            nodes: &node_rows,
            usage: &usage_rows,
        },
        quarantine::InfoChanges {
            cleared: &info.quarantine,
            usage: info.usage.as_deref(),
            relaid: relaid_infos,
            deleted: old_infos,
        },
    )?;
    let keys = state.map(|state| {
        let secret = state.net_secret_key;
        (
            CredentialEncryptionKey::derive(&secret),
            NodeVaultKey::derive(&secret),
        )
    });
    let secret_key = keys.as_ref().map(|(secret_key, _)| secret_key);
    let mut secrets = Vec::new();
    let mut secrets_skipped = Vec::new();
    for name in SEALED_KEYSPACES {
        let rows = db.keyspace(name, KeyspaceCreateOptions::default)?;
        let sealed = seal_rows(&db, &rows, name, secret_key, &mut secrets_skipped)?;
        secrets.push((rows, sealed));
    }
    let vault_rows = db.keyspace(NODE_VAULT_KEYSPACE, KeyspaceCreateOptions::default)?;
    let mut moves = Vec::new();
    for moved in vault::MOVED_KEYSPACES {
        let rows = db.keyspace(moved.0, KeyspaceCreateOptions::default)?;
        let found = vault::vault_rows(&db, &rows, moved, keys.as_ref(), &mut secrets_skipped)?;
        moves.push((rows, found));
    }
    let now_ms = aruna_clock::unix_timestamp_millis();
    let tombstones = removal.tombstones(now_ms)?;
    let tasks =
        recipes::outstanding_tasks(&db, &work_rows, layout_before, now_ms, &mut unknown_rows)?;

    let mut txn = db.write_tx()?;
    for (keyspace, rows) in [
        (&record_rows, &records.rows),
        (&pending_rows, &pending.rows),
        (&conflict_rows, &conflicts.rows),
        (&config_rows, &configs.rows),
        (&document_rows, &histories.rows),
        (&onboarding_rows, &expiries.rows),
        (&mapping_rows, &mappings.rows),
        (&outbox_rows, &outbox.rows),
        (&outbox_rows, &git_outbox.rows),
        (&outbox_rows, &removals.rows),
        (&outbox_rows, &install_writes.rows),
        (&journal_rows, &journal_events.rows),
        (&forward_rows, &forward_events.rows),
        (&waiting_rows, &waiting_events.rows),
        (&run_rows, &run_events.rows),
        (&git_rows, &git_records.rows),
        (&size_rows, &sizes.rows),
        (&version_rows, &versions.rows),
        (&reference_rows, &references.rows),
        (&root_rows, &roots),
        (&bucket_rows, &buckets.rows),
        (&login_rows, &logins.rows),
        (&index_rows, &index.writes),
        (&job_rows, &jobs.rows),
        (&dedup_rows, &dedup.rows),
        (&state_rows, &checkpoints.rows),
        (&staging_rows, &staged.rewrites.rows),
        (&owner_rows, &stale.owner_writes),
        (&cleanup_rows, &old_uploads.blob_deletes),
        (&work_rows, &tasks.rows),
    ]
    .into_iter()
    .chain(
        secrets
            .iter()
            .map(|(keyspace, sealed)| (keyspace, &sealed.rows)),
    )
    .chain(moves.iter().map(|(_, moved)| (&vault_rows, &moved.rows)))
    .chain(
        relaid_rows
            .iter()
            .map(|(keyspace, _, rows)| (*keyspace, rows)),
    ) {
        for (key, value) in rows {
            txn.insert(keyspace.clone(), key.clone(), value.clone());
        }
    }
    for key in &projections {
        txn.remove(cache_rows.clone(), key.clone());
    }
    for key in &index.removes {
        txn.remove(index_rows.clone(), key.clone());
    }
    for (keyspace, keys) in [
        (&session_rows, &stale.sessions),
        (&expiry_rows, &stale.expiries),
        (&owner_rows, &stale.owner_removes),
        (&upload_rows, &old_uploads.uploads),
        (&part_rows, &old_uploads.parts),
        (&applied_rows, &info.cursors),
        (&quarantine_rows, &info.quarantine),
        (&outbox_rows, &info.outbox),
    ] {
        for key in keys {
            txn.remove(keyspace.clone(), key.clone());
        }
    }
    for (keyspace, moved) in &moves {
        for key in &moved.removed {
            txn.remove(keyspace.clone(), key.clone());
        }
    }
    for (keyspace, _, keys) in &stale_rows {
        for key in keys {
            txn.remove((*keyspace).clone(), key.clone());
        }
    }
    if let Some(usage) = &info.usage {
        txn.insert(usage_rows.clone(), QUARANTINE_USAGE_KEY, usage.clone());
    }
    // Last, so the recovered node info and usage win over the rewrites they were computed on.
    for key in &infos.removed {
        txn.remove(quarantine_rows.clone(), key.clone());
    }
    for (key, value) in &infos.documents {
        txn.insert(node_rows.clone(), key.clone(), value.clone());
    }
    if let Some(usage) = &infos.usage {
        txn.insert(usage_rows.clone(), QUARANTINE_USAGE_KEY, usage.clone());
    }
    for (name, keys) in &removal.rows {
        let keyspace = db.keyspace(name, KeyspaceCreateOptions::default)?;
        for key in keys {
            txn.remove(keyspace.clone(), key.clone());
        }
    }
    for (name, key, value) in tombstones.iter().flatten() {
        let keyspace = db.keyspace(name, KeyspaceCreateOptions::default)?;
        txn.insert(keyspace, key.to_vec(), value.to_vec());
    }
    txn.commit()?.map_err(|_| {
        ExplorerError::Decode("migration conflicted with a running node".to_string())
    })?;
    // The node rows go first, so an interrupted purge still finds `/node-info-v2` and resumes.
    let (info_ops, fanout_cursors) = info_topics::purge_topics(&sync_path, &info.topics)?;
    let families_scheduled =
        prune_index::missing_index(&db, [&record_rows, &pending_rows, &conflict_rows], now_ms)?;
    let blob_heads = layouts::blob_heads(&db, &head_rows, &deleted_versions)?;
    drop(deleted_versions);
    // Each batch commits on its own; a rerun skips the rows an earlier run already rewrote.
    let audits = trailing::missing_fields::<AdminAuditRecord>(
        &db,
        &audit_rows,
        trailing::AUDIT,
        &mut unknown_rows,
    )?;
    let harvests = trailing::missing_fields::<HarvestSource>(
        &db,
        &harvest_rows,
        trailing::HARVEST,
        &mut unknown_rows,
    )?;
    let mirrors = trailing::missing_fields::<SyncMirrorRecord>(
        &db,
        &mirror_rows,
        trailing::MIRROR,
        &mut unknown_rows,
    )?;
    let timers = trailing::missing_fields::<PersistedTaskTimer>(
        &db,
        &timer_rows,
        trailing::TIMERS,
        &mut unknown_rows,
    )?;
    let workflow_tasks = trailing::missing_fields::<WorkflowTaskRecord>(
        &db,
        &workflow_task_rows,
        trailing::WORKFLOW_TASKS,
        &mut unknown_rows,
    )?;
    let workflows = trailing::missing_fields::<WorkflowRecord>(
        &db,
        &workflow_rows,
        trailing::WORKFLOWS,
        &mut unknown_rows,
    )?;
    let workflow_runs = trailing::missing_fields::<WorkflowRunRecord>(
        &db,
        &workflow_run_rows,
        trailing::WORKFLOW_RUNS,
        &mut unknown_rows,
    )?;
    let applets = trailing::missing_fields_prefix::<Applet>(
        &db,
        &applet_rows,
        trailing::APPLETS,
        &applet_record_prefix(),
        &mut unknown_rows,
    )?;
    let import_intents = trailing::missing_fields::<WriteIntent>(
        &db,
        &import_intent_rows,
        trailing::IMPORT_INTENTS,
        &mut unknown_rows,
    )?;
    let task_rows = trailing::missing_fields_prefix::<TaskRow>(
        &db,
        &work_rows,
        trailing::TASKS,
        &[TASK_ROW],
        &mut unknown_rows,
    )?;
    let (multipart_owners_written, ownerless_summaries) = layout_three::upgrade(&db)?;
    // Last, and only after a clean run: unknown rows or unopened secrets keep the old number.
    let layout_after = if unknown_rows.is_empty() && secrets_skipped.is_empty() {
        Some(node_layout::write_layout(&db, layout_before)?)
    } else {
        layout_before
    };

    Ok(MigrateOutput {
        database_path: database_path.to_string(),
        sync_path: found_sync,
        layout_before,
        layout_after,
        records_scanned: records.scanned,
        records_rewritten: records.rows.len(),
        pending_scanned: pending.scanned,
        pending_rewritten: pending.rows.len(),
        conflicts_scanned: conflicts.scanned,
        conflicts_rewritten: conflicts.rows.len(),
        old_families_deleted: removal.family_count(),
        old_runs_deleted: removal.counts(),
        run_crates_kept: removal.run_crates,
        families_tombstoned: tombstones.len(),
        abandoned_attempts,
        projections_cleared: projections.len(),
        realm_configs_scanned: configs.scanned,
        realm_configs_rewritten: configs.rows.len(),
        node_histories_scanned: histories.scanned,
        node_histories_rewritten: histories.rows.len(),
        quarantined_infos_scanned: infos.scanned,
        node_infos_recovered: infos.documents.len(),
        quarantine_rows_cleared: infos.removed.len(),
        secrets_scanned: secrets.iter().map(|(_, sealed)| sealed.scanned).sum(),
        secrets_sealed: secrets.iter().map(|(_, sealed)| sealed.rows.len()).sum(),
        secrets_skipped,
        vault_scanned: moves.iter().map(|(_, moved)| moved.scanned).sum(),
        vault_moved: moves.iter().map(|(_, moved)| moved.rows.len()).sum(),
        mappings_scanned: mappings.scanned,
        mappings_rewritten: mappings.rows.len(),
        outbox_scanned: outbox.scanned,
        outbox_rewritten: outbox.rows.len(),
        identifier_index_written: index.writes.len(),
        identifier_index_removed: index.removes.len(),
        jobs_scanned: jobs.scanned,
        jobs_rewritten: jobs.rows.len(),
        job_dedup_scanned: dedup.scanned,
        job_dedup_rewritten: dedup.rows.len(),
        checkpoints_scanned: checkpoints.scanned,
        checkpoints_rewritten: checkpoints.rows.len(),
        git_records_scanned: git_records.scanned,
        git_records_rewritten: git_records.rows.len(),
        git_outbox_rewritten: git_outbox.rows.len(),
        outbox_removals_rewritten: removals.rows.len(),
        outbox_installs_rewritten: install_writes.rows.len(),
        plugin_events_rewritten: [
            &journal_events,
            &forward_events,
            &waiting_events,
            &run_events,
        ]
        .iter()
        .map(|rewrites| rewrites.rows.len())
        .sum(),
        event_sizes_written: sizes.rows.len(),
        sessions_scanned: stale.scanned,
        sessions_deleted: stale.sessions.len(),
        uploads_scanned: old_uploads.scanned,
        uploads_deleted: old_uploads.uploads.len(),
        upload_parts_deleted: old_uploads.parts.len(),
        upload_blobs_queued: old_uploads.blob_deletes.len(),
        versions_scanned: versions.scanned,
        versions_rewritten: versions.rows.len(),
        connector_references_written: references.rows.len(),
        source_roots_written: roots.len(),
        buckets_scanned: buckets.scanned,
        buckets_rewritten: buckets.rows.len(),
        info_ops_deleted: info_ops,
        info_outbox_deleted: info.outbox.len(),
        info_quarantine_deleted: info.quarantine.len(),
        info_cursors_deleted: info.cursors.len() + fanout_cursors,
        user_sessions_scanned: logins.scanned,
        user_sessions_rewritten: logins.rows.len(),
        families_scheduled,
        staging_checkpoints_rewritten: staged.rewrites.rows.len(),
        relaid_rows: counts(
            relaid_rows
                .iter()
                .map(|(_, name, rows)| (*name, rows.len()))
                .chain(std::iter::once((BLOB_HEAD_KEYSPACE, blob_heads))),
        ),
        stale_rows_deleted: counts(stale_rows.iter().map(|(_, name, keys)| (*name, keys.len()))),
        audit_rows_scanned: audits.scanned,
        audit_rows_rewritten: audits.rewritten,
        harvest_sources_scanned: harvests.scanned,
        harvest_sources_rewritten: harvests.rewritten,
        mirror_repairs_scanned: mirrors.scanned,
        mirror_repairs_rewritten: mirrors.rewritten,
        outbox_incarnations_scanned: incarnations.scanned,
        outbox_incarnations_rewritten: incarnations.rewritten,
        timers_scanned: timers.scanned,
        timers_rewritten: timers.rewritten,
        workflow_tasks_scanned: workflow_tasks.scanned,
        workflow_tasks_rewritten: workflow_tasks.rewritten,
        workflows_scanned: workflows.scanned,
        workflows_rewritten: workflows.rewritten,
        workflow_runs_scanned: workflow_runs.scanned,
        workflow_runs_rewritten: workflow_runs.rewritten,
        applets_scanned: applets.scanned,
        applets_rewritten: applets.rewritten,
        import_intents_scanned: import_intents.scanned,
        import_intents_rewritten: import_intents.rewritten,
        task_rows_scanned: task_rows.scanned,
        task_rows_rewritten: task_rows.rewritten,
        tasks_settled: tasks.rows.len(),
        onboarding_secrets_scanned: expiries.scanned,
        expiry_rows_written: expiries.rows.len(),
        multipart_owners_written,
        ownerless_summaries,
        unknown_rows,
    })
}

/// The keyspace every document sync store holds.
const SYNC_RECORDS: &str = "records";

/// Opens the document sync store at `path`. Only a node that has not run its document sync may
/// lack the default folder. A named folder, a link to a missing folder and a node whose sync ran
/// (`synced`) must lead to a store.
fn sync_store(
    path: &Path,
    named: bool,
    synced: bool,
) -> Result<Option<irokle::FjallStorage>, ExplorerError> {
    let refused = |found: &str| {
        ExplorerError::Refused(format!(
            "{found} at {}; name the folder in DOCUMENT_SYNC_STORAGE_PATH of this node with \
             --sync-path, with its volume mounted",
            path.display()
        ))
    };
    // `try_exists` reports a link to a missing folder as absent; its own entry tells them apart.
    match std::fs::symlink_metadata(path) {
        Ok(entry) if entry.is_symlink() && !path.try_exists()? => {
            return Err(refused("a link to a missing folder"));
        }
        Ok(_) => {}
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
        Err(_) if named || synced => return Err(refused("no document sync store")),
        Err(_) => return Ok(None),
    }
    if !path.join(node_layout::FJALL_MARKER).try_exists()? {
        return Err(refused("no document sync store"));
    }
    let sync_db = OptimisticTxDatabase::builder(path)
        .cache_size(aruna_core::persistence::CACHE_BYTES)
        .open()?;
    // Irokle creates its keyspace in any database it opens, such as the metadata store.
    if !sync_db.keyspace_exists(SYNC_RECORDS) {
        return Err(refused("a database without document sync records"));
    }
    Ok(Some(irokle::FjallStorage::from_database(sync_db)?))
}

/// Whether the node ran its document sync. It writes each fact only after it opened its sync
/// store: a finished first start, the join phase after the realm documents arrived, and any row
/// of the applied-ops keyspace, which only document apply writes.
fn sync_ran(db: &OptimisticTxDatabase) -> Result<bool, ExplorerError> {
    // Opening a missing keyspace would create it.
    let state = if db.keyspace_exists(NODE_STATE_KEYSPACE) {
        node_state(db)?
    } else {
        None
    };
    if state.is_some_and(|state| {
        state.status == PersistedNodeStatus::Complete
            || state.onboarding_phase == Some(OnboardingPhase::CoreDocumentsFetched)
    }) {
        return Ok(true);
    }
    if !db.keyspace_exists(APPLIED_OPS_KEYSPACE) {
        return Ok(false);
    }
    let applied = db.keyspace(APPLIED_OPS_KEYSPACE, KeyspaceCreateOptions::default)?;
    Ok(!db.read_tx().is_empty(&applied)?)
}

/// The keyspace `name` when the database holds it, looked up without creating a missing one.
fn existing(
    db: &OptimisticTxDatabase,
    name: &str,
) -> Result<Option<OptimisticTxKeyspace>, ExplorerError> {
    if !db.keyspace_exists(name) {
        return Ok(None);
    }
    Ok(Some(db.keyspace(name, KeyspaceCreateOptions::default)?))
}

/// Node info documents in their older padded shape. An alpha.206 document is deleted instead.
fn node_documents<'k>(
    db: &OptimisticTxDatabase,
    keyspace: &'k OptimisticTxKeyspace,
) -> Result<layouts::KeyspaceRows<'k>, ExplorerError> {
    let rows = rewrite_rows(db, keyspace, NODE_INFO_KEYSPACE, |value| {
        if compute::old_document(value)
            || session_refs::decode::<NodeInfoDocument>(value, &[]).is_ok()
        {
            return Ok(None);
        }
        let mut last_error = postcard::Error::DeserializeUnexpectedEnd;
        for layout in compute::NODE_INFO_LAYOUTS {
            match session_refs::decode::<NodeInfoDocument>(value, layout) {
                Ok(current) => return Ok(Some(postcard::to_allocvec(&current)?)),
                Err(error) => last_error = error,
            }
        }
        Err(last_error)
    })?;
    Ok((keyspace, NODE_INFO_KEYSPACE, rows.rows))
}

/// The node state, with the realm and the secret the node derives its sealing keys from.
pub(crate) fn node_state(
    db: &OptimisticTxDatabase,
) -> Result<Option<PersistedNodeState>, ExplorerError> {
    let rows = db.keyspace(NODE_STATE_KEYSPACE, KeyspaceCreateOptions::default)?;
    let Some(value) = db.read_tx().get(&rows, NODE_STATE_KEY)? else {
        return Ok(None);
    };
    let state = postcard::from_bytes::<PersistedNodeState>(&value)
        .map_err(|error| decode_error(NODE_STATE_KEYSPACE, NODE_STATE_KEY, error))?;
    Ok(Some(state))
}

/// Seals plain secret rows; rows that already open with the node key stay unchanged.
/// Rows that are neither are added to `skipped` and left as they are.
fn seal_rows(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    name: &str,
    secret_key: Option<&CredentialEncryptionKey>,
    skipped: &mut Vec<String>,
) -> Result<Rewrites, ExplorerError> {
    let plain = |value: &[u8]| match name {
        CONNECTOR_SECRET_KEYSPACE => SourceConnectorSecret::from_bytes(value).is_ok(),
        _ => false,
    };
    let mut scanned = 0;
    let mut rows = Vec::new();
    for entry in db.read_tx().iter(keyspace) {
        let (key, value) = entry.into_inner()?;
        scanned += 1;
        let Some(secret_key) = secret_key else {
            skipped.push(row_note(name, &key, "no node state to derive the key from"));
            continue;
        };
        let aad = row_aad(name, &key);
        if open_bytes(secret_key, &value, &aad).is_ok() {
            continue;
        }
        if !plain(&value) {
            skipped.push(row_note(name, &key, "neither sealed nor a plain secret"));
            continue;
        }
        let sealed = seal_bytes(secret_key, &value, &aad, rand::random::<[u8; 24]>())
            .map_err(|error| decode_error(name, &key, error))?;
        rows.push((key.to_vec(), sealed));
    }
    Ok(Rewrites { scanned, rows })
}

/// Rows of one keyspace that must be written back, plus how many were read.
struct Rewrites {
    scanned: usize,
    rows: Vec<(Vec<u8>, Vec<u8>)>,
}

fn rewrites<Current, Legacy>(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    name: &str,
) -> Result<Rewrites, ExplorerError>
where
    Current: Serialize + for<'a> Deserialize<'a> + From<Legacy>,
    Legacy: for<'a> Deserialize<'a>,
{
    rewrite_rows(db, keyspace, name, rewritten::<Current, Legacy>)
}

/// Rows of one keyspace that `rewrite` re-encodes; a row it cannot read stops the migration.
fn rewrite_rows(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    name: &str,
    rewrite: impl Fn(&[u8]) -> Result<Option<Vec<u8>>, postcard::Error>,
) -> Result<Rewrites, ExplorerError> {
    let mut scanned = 0;
    let mut rows = Vec::new();
    for entry in db.read_tx().iter(keyspace) {
        let (key, value) = entry.into_inner()?;
        scanned += 1;
        match rewrite(value.as_ref()) {
            Ok(Some(bytes)) => rows.push((key.to_vec(), bytes)),
            Ok(None) => {}
            Err(error) => return Err(decode_error(name, &key, error)),
        }
    }
    Ok(Rewrites { scanned, rows })
}

/// Realm configs gained the catch-up wait, idle timeout, federation, portal features, replica
/// quota, email, vault, secrets, plugins, installs and feature policy, in that order. Postcard
/// is positional, so appending the defaults an older row lacks re-encodes it.
fn realm_configs(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
) -> Result<Rewrites, ExplorerError> {
    let mut scanned = 0;
    let mut rows = Vec::new();
    for entry in db.read_tx().iter(keyspace) {
        let (key, value) = entry.into_inner()?;
        scanned += 1;
        if RealmConfigDocument::from_bytes(&value).is_ok() {
            continue;
        }
        let bytes = realm_config_suffix(&value)
            .or_else(|| federation::upgraded(&value))
            .or_else(|| installs::upgraded(&value))
            .ok_or_else(|| decode_error(REALM_CONFIG_KEYSPACE, &key, "unknown shape"))?;
        rows.push((key.to_vec(), bytes));
    }
    Ok(Rewrites { scanned, rows })
}

/// Appends the trailing defaults an older row lacks, shortest suffix first, so
/// a row missing only the newest value keeps the one it already has.
fn realm_config_suffix(value: &[u8]) -> Option<Vec<u8>> {
    let policy = postcard::to_allocvec(&BTreeMap::<Feature, FeatureMode>::new()).ok()?;
    let installs = [
        postcard::to_allocvec(&Vec::<PluginInstall>::new()).ok()?,
        policy.clone(),
    ]
    .concat();
    let plugins = [
        postcard::to_allocvec(&Vec::<PublishedPlugin>::new()).ok()?,
        installs.clone(),
    ]
    .concat();
    let secrets = [
        postcard::to_allocvec(&Vec::<SecretRecord>::new()).ok()?,
        plugins.clone(),
    ]
    .concat();
    let vault = [
        postcard::to_allocvec(&Vec::<RealmVaultRecord>::new()).ok()?,
        secrets.clone(),
    ]
    .concat();
    let email = [
        postcard::to_allocvec(&None::<RealmEmailProfile>).ok()?,
        vault.clone(),
    ]
    .concat();
    let replicas = [
        postcard::to_allocvec(&ReplicaQuota::default()).ok()?,
        email.clone(),
    ]
    .concat();
    let features = postcard::to_allocvec(&BTreeMap::<String, bool>::new()).ok()?;
    let federation = postcard::to_allocvec(&None::<FederationSettings>).ok()?;
    let idle = postcard::to_allocvec(&IDLE_AFTER_MS).ok()?;
    let catch_up = postcard::to_allocvec(&CATCH_UP_MS).ok()?;
    let features_on = [features.as_slice(), &replicas].concat();
    let federation_on = [federation.as_slice(), &features_on].concat();
    let idle_on = [idle.as_slice(), &federation_on].concat();
    let both = [catch_up.as_slice(), &idle_on].concat();
    for suffix in [
        policy,
        installs,
        plugins,
        secrets,
        vault,
        email,
        replicas,
        features_on,
        federation_on,
        idle_on,
        both,
    ] {
        let mut bytes = value.to_vec();
        bytes.extend_from_slice(&suffix);
        if RealmConfigDocument::from_bytes(&bytes).is_ok() {
            return Some(bytes);
        }
    }
    None
}

fn keys(
    db: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
) -> Result<Vec<Vec<u8>>, ExplorerError> {
    let mut keys = Vec::new();
    for entry in db.read_tx().iter(keyspace) {
        keys.push(entry.into_inner()?.0.to_vec());
    }
    Ok(keys)
}

/// Rewrites one row into the current shape. `None` means every byte reads as the current type,
/// so the migration leaves it alone; a round trip cannot tell, as maps encode in another order.
fn rewritten<Current, Legacy>(value: &[u8]) -> Result<Option<Vec<u8>>, postcard::Error>
where
    Current: Serialize + for<'a> Deserialize<'a> + From<Legacy>,
    Legacy: for<'a> Deserialize<'a>,
{
    if session_refs::decode::<Current>(value, &[]).is_ok() {
        return Ok(None);
    }
    let legacy: Legacy = postcard::from_bytes(value)?;
    Ok(Some(postcard::to_allocvec(&Current::from(legacy))?))
}

/// Rewrites a row stored before the structs `layout` names gained their later fields, in the
/// current or the `Legacy` shape. `None` means every byte reads as the current shape; maps
/// re-encode in another order, so a round trip cannot tell.
fn relaid<Current, Legacy>(value: &[u8], layout: Layout) -> Result<Option<Vec<u8>>, postcard::Error>
where
    Current: Serialize + DeserializeOwned + From<Legacy>,
    Legacy: DeserializeOwned,
{
    if session_refs::decode::<Current>(value, &[]).is_ok() {
        return Ok(None);
    }
    let current = match session_refs::decode::<Current>(value, layout) {
        Ok(current) => current,
        Err(_) => session_refs::decode::<Legacy>(value, layout)?.into(),
    };
    Ok(Some(postcard::to_allocvec(&current)?))
}

fn git_record(value: &[u8]) -> Result<Option<Vec<u8>>, postcard::Error> {
    relaid::<GitRecord, git::LegacyRecord>(value, git::LAYOUT)
}

fn decode_error(name: &str, key: &[u8], error: impl std::fmt::Display) -> ExplorerError {
    ExplorerError::Decode(row_note(name, key, error))
}

fn row_note(name: &str, key: &[u8], reason: impl std::fmt::Display) -> String {
    format!("{name}/{}: {reason}", hex::encode(key))
}

/// Previous shape of `PhysicalExecutionResult`, before the bounded stdout and
/// stderr tails were added.
#[derive(Serialize, Deserialize)]
struct LegacyResult {
    exit_code: Option<i32>,
    output_digest: Option<[u8; 32]>,
    message: Option<ResultMessage>,
}

/// Previous shape of `ExecutionUpdate`: identical except for its result.
#[derive(Serialize, Deserialize)]
struct LegacyUpdate {
    execution_id: Ulid,
    submission_id: SubmissionId,
    request_digest: [u8; 32],
    executor_node_id: NodeId,
    sequence: u64,
    previous_digest: [u8; 32],
    state: PhysicalExecutionState,
    observed_at_ms: u64,
    result: Option<LegacyResult>,
}

/// Previous shape of `JobFamilyRecord`: only the update variant differs.
#[derive(Serialize, Deserialize)]
enum LegacyFamilyRecord {
    Spec(Box<LogicalJobSpec>),
    Claim(SubmissionClaim),
    Budget(WitnessBudgetRecord),
    Launch(Box<LaunchIntent>),
    Receipt(Box<ExecutionReceipt>),
    Update(Box<LegacyUpdate>),
    Output(Box<ExecutionOutputRecord>),
    Cancel(JobCancelRecord),
}

/// Previous shape of `JobRecordEnvelope`.
#[derive(Serialize, Deserialize)]
struct LegacyEnvelope {
    realm_id: RealmId,
    record: LegacyFamilyRecord,
    published_by: NodeId,
    signature: iroh::Signature,
}

/// Previous shape of `PendingRecord`.
#[derive(Serialize, Deserialize)]
struct LegacyPending {
    envelope: LegacyEnvelope,
    need: PendingNeed,
    first_seen_ms: u64,
    attempts: u32,
}

/// Previous shape of `ConflictRecord`.
#[derive(Serialize, Deserialize)]
struct LegacyConflict {
    envelope: LegacyEnvelope,
    retained: [u8; 32],
    observed_at_ms: u64,
    relayed_by: Option<NodeId>,
}

impl From<LegacyResult> for PhysicalExecutionResult {
    fn from(legacy: LegacyResult) -> Self {
        Self {
            exit_code: legacy.exit_code,
            output_digest: legacy.output_digest,
            message: legacy.message,
            stdout: None,
            stderr: None,
        }
    }
}

impl From<LegacyUpdate> for ExecutionUpdate {
    fn from(legacy: LegacyUpdate) -> Self {
        Self {
            execution_id: legacy.execution_id,
            submission_id: legacy.submission_id,
            request_digest: legacy.request_digest,
            executor_node_id: legacy.executor_node_id,
            sequence: legacy.sequence,
            previous_digest: legacy.previous_digest,
            state: legacy.state,
            observed_at_ms: legacy.observed_at_ms,
            result: legacy.result.map(Into::into),
        }
    }
}

impl From<LegacyFamilyRecord> for JobFamilyRecord {
    fn from(legacy: LegacyFamilyRecord) -> Self {
        match legacy {
            LegacyFamilyRecord::Spec(spec) => Self::Spec(spec),
            LegacyFamilyRecord::Claim(claim) => Self::Claim(claim),
            LegacyFamilyRecord::Budget(budget) => Self::Budget(budget),
            LegacyFamilyRecord::Launch(launch) => Self::Launch(launch),
            LegacyFamilyRecord::Receipt(receipt) => Self::Receipt(receipt),
            LegacyFamilyRecord::Update(update) => Self::Update(Box::new((*update).into())),
            LegacyFamilyRecord::Output(output) => Self::Output(output),
            LegacyFamilyRecord::Cancel(cancel) => Self::Cancel(cancel),
        }
    }
}

impl From<LegacyEnvelope> for JobRecordEnvelope {
    fn from(legacy: LegacyEnvelope) -> Self {
        Self {
            realm_id: legacy.realm_id,
            record: legacy.record.into(),
            published_by: legacy.published_by,
            signature: legacy.signature,
        }
    }
}

impl From<LegacyPending> for PendingRecord {
    fn from(legacy: LegacyPending) -> Self {
        Self {
            envelope: legacy.envelope.into(),
            need: legacy.need,
            first_seen_ms: legacy.first_seen_ms,
            attempts: legacy.attempts,
        }
    }
}

impl From<LegacyConflict> for ConflictRecord {
    fn from(legacy: LegacyConflict) -> Self {
        Self {
            envelope: legacy.envelope.into(),
            retained: legacy.retained,
            observed_at_ms: legacy.observed_at_ms,
            relayed_by: legacy.relayed_by,
        }
    }
}

/// The steps alone, for test databases that hold the rows of one step but no node identity. They
/// leave attempts on outside executors behind.
#[cfg(test)]
fn migrate_output(database_path: &str) -> Result<MigrateOutput, ExplorerError> {
    let db = OptimisticTxDatabase::builder(Path::new(database_path))
        .cache_size(aruna_core::persistence::CACHE_BYTES)
        .open()?;
    run_steps(db, database_path, None, true)
}

/// The steps alone, refusing to leave attempts on outside executors behind.
#[cfg(test)]
fn migrate_checked(database_path: &str) -> Result<MigrateOutput, ExplorerError> {
    let db = OptimisticTxDatabase::builder(Path::new(database_path))
        .cache_size(aruna_core::persistence::CACHE_BYTES)
        .open()?;
    run_steps(db, database_path, None, false)
}

#[cfg(test)]
mod tests {
    use super::{
        LegacyConflict, LegacyEnvelope, LegacyFamilyRecord, LegacyPending, LegacyResult,
        LegacyUpdate, check_output, migrate_output, migrate_stores,
    };
    use crate::error::CliError;
    use aruna_core::keyspaces::{CONNECTOR_SECRET_KEYSPACE, NODE_VAULT_KEYSPACE};
    use aruna_core::keyspaces::{
        FAMILY_CONFLICT_KEYSPACE, FAMILY_PENDING_KEYSPACE, FAMILY_PROJECTION_KEYSPACE,
        FAMILY_RECORD_KEYSPACE, REALM_CONFIG_KEYSPACE,
    };
    use aruna_core::node::vault::NodeVaultKey;
    use aruna_core::structs::execution::job::family::{
        ExecutionUpdate, JobFamilyRecord, JobRecordEnvelope, PhysicalExecutionState, ResultMessage,
        SubmissionId,
    };
    use aruna_core::structs::execution::job::record_rows::{
        PendingNeed, PendingRecord, ProjectionCache,
    };
    use aruna_core::structs::identity::features::{Feature, FeatureMode};
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
    use aruna_core::structs::placement::compute_config::{CATCH_UP_MS, IDLE_AFTER_MS};
    use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase, Readable};
    use std::collections::BTreeMap;
    use std::path::Path;
    use tempfile::tempdir;
    use ulid::Ulid;

    const REALM: RealmId = RealmId([3u8; 32]);

    fn secret() -> iroh::SecretKey {
        iroh::SecretKey::from_bytes(&[7u8; 32])
    }

    /// A terminal update in the shape stored before the tails existed.
    fn legacy_update() -> LegacyUpdate {
        LegacyUpdate {
            execution_id: Ulid::from_bytes([1u8; 16]),
            submission_id: SubmissionId([2u8; 32]),
            request_digest: [3u8; 32],
            executor_node_id: secret().public(),
            sequence: 1,
            previous_digest: [4u8; 32],
            state: PhysicalExecutionState::Succeeded,
            observed_at_ms: 1_000,
            result: Some(LegacyResult {
                exit_code: Some(0),
                output_digest: Some([5u8; 32]),
                message: ResultMessage::tail("boom"),
            }),
        }
    }

    fn legacy_envelope() -> LegacyEnvelope {
        LegacyEnvelope {
            realm_id: REALM,
            record: LegacyFamilyRecord::Update(Box::new(legacy_update())),
            published_by: secret().public(),
            signature: secret().sign(b"legacy"),
        }
    }

    /// The same update in the current shape, so a current row is recognisable.
    fn current_envelope() -> JobRecordEnvelope {
        let update: ExecutionUpdate = legacy_update().into();
        JobRecordEnvelope::sign(REALM, JobFamilyRecord::Update(Box::new(update)), &secret())
            .expect("record signs")
    }

    pub(super) fn write(path: &Path, keyspace: &str, entries: Vec<(&[u8], Vec<u8>)>) {
        let db = OptimisticTxDatabase::builder(path).open().unwrap();
        let keyspace = db
            .keyspace(keyspace, KeyspaceCreateOptions::default)
            .unwrap();
        let mut txn = db.write_tx().unwrap();
        for (key, value) in entries {
            txn.insert(keyspace.clone(), key, value);
        }
        txn.commit().unwrap().unwrap();
    }

    /// `bytes` with every copy of `current` cut by its last `removed` bytes: a nested value in
    /// a layout that lacked its trailing fields.
    pub(super) fn strip(bytes: &[u8], current: &[u8], removed: usize) -> Vec<u8> {
        let mut out = Vec::new();
        let mut rest = bytes;
        while let Some(at) = rest.windows(current.len()).position(|part| part == current) {
            out.extend_from_slice(&rest[..at + current.len() - removed]);
            rest = &rest[at + current.len()..];
        }
        out.extend_from_slice(rest);
        out
    }

    pub(super) fn read(path: &Path, keyspace: &str) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let db = OptimisticTxDatabase::builder(path).open().unwrap();
        let keyspace = db
            .keyspace(keyspace, KeyspaceCreateOptions::default)
            .unwrap();
        db.read_tx()
            .iter(&keyspace)
            .map(|entry| {
                let (key, value) = entry.into_inner().unwrap();
                (key.to_vec(), value.to_vec())
            })
            .collect()
    }

    #[test]
    fn rewrites_legacy_updates() {
        // A hand-encoded legacy row must decode as the current shape with empty
        // tails, and a row already current must stay byte-identical.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        let legacy = postcard::to_allocvec(&legacy_envelope()).unwrap();
        let current = postcard::to_allocvec(&current_envelope()).unwrap();
        write(
            &path,
            FAMILY_RECORD_KEYSPACE,
            vec![(b"old", legacy), (b"new", current.clone())],
        );

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        assert_eq!((output.records_scanned, output.records_rewritten), (2, 1));
        let rows = read(&path, FAMILY_RECORD_KEYSPACE);
        assert_eq!(rows[b"new".as_slice()], current);
        let migrated: JobRecordEnvelope =
            postcard::from_bytes(&rows[b"old".as_slice()]).expect("row decodes");
        let JobFamilyRecord::Update(update) = &migrated.record else {
            panic!("the row is an update");
        };
        let result = update.result.as_ref().expect("terminal result");
        assert_eq!(result.exit_code, Some(0));
        assert_eq!(
            result.message.as_ref().map(ResultMessage::as_str),
            Some("boom")
        );
        assert!(result.stdout.is_none() && result.stderr.is_none());

        let again = migrate_output(path.to_str().unwrap()).unwrap();
        assert_eq!(again.records_rewritten, 0);
    }

    #[test]
    fn rewrites_held_envelopes() {
        // Pending and conflict rows wrap the same envelope, so both shapes are
        // re-encoded too.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        let pending = postcard::to_allocvec(&LegacyPending {
            envelope: legacy_envelope(),
            need: PendingNeed::LocalView,
            first_seen_ms: 9,
            attempts: 2,
        })
        .unwrap();
        let conflict = postcard::to_allocvec(&LegacyConflict {
            envelope: legacy_envelope(),
            retained: [6u8; 32],
            observed_at_ms: 11,
            relayed_by: None,
        })
        .unwrap();
        write(&path, FAMILY_PENDING_KEYSPACE, vec![(b"p", pending)]);
        write(&path, FAMILY_CONFLICT_KEYSPACE, vec![(b"c", conflict)]);

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        assert_eq!((output.pending_scanned, output.pending_rewritten), (1, 1));
        assert_eq!(
            (output.conflicts_scanned, output.conflicts_rewritten),
            (1, 1)
        );
        let rows = read(&path, FAMILY_PENDING_KEYSPACE);
        let migrated: PendingRecord =
            postcard::from_bytes(&rows[b"p".as_slice()]).expect("row decodes");
        assert_eq!(migrated.attempts, 2);

        let again = migrate_output(path.to_str().unwrap()).unwrap();
        assert_eq!((again.pending_rewritten, again.conflicts_rewritten), (0, 0));
    }

    #[test]
    fn clears_projection_cache() {
        // The projection row is derived, so the migration drops it and the node
        // rebuilds it from the immutable records.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        let cache = postcard::to_allocvec(&ProjectionCache::invalidated(None)).unwrap();
        write(&path, FAMILY_PROJECTION_KEYSPACE, vec![(b"f", cache)]);

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        assert_eq!(output.projections_cleared, 1);
        assert!(read(&path, FAMILY_PROJECTION_KEYSPACE).is_empty());
        let again = migrate_output(path.to_str().unwrap()).unwrap();
        assert_eq!(again.projections_cleared, 0);
    }

    #[test]
    fn rewrites_realm_configs() {
        // Legacy documents decode with default timeouts, no federation settings, no portal
        // features, no replica quota, no email, an empty vault, no named secrets, no published
        // plugins and no installs. Current rows stay byte-identical.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        let document = RealmConfigDocument::new(REALM, Vec::new(), 3);
        let current = postcard::to_allocvec(&document).unwrap();
        // Every legacy layout ends where the fields it lacks would start.
        let features = postcard::to_allocvec(&BTreeMap::<String, bool>::new()).unwrap();
        let federation = postcard::to_allocvec(&None::<super::FederationSettings>).unwrap();
        let idle = postcard::to_allocvec(&IDLE_AFTER_MS).unwrap();
        let catch_up = postcard::to_allocvec(&CATCH_UP_MS).unwrap();
        let replicas = postcard::to_allocvec(&super::ReplicaQuota::default()).unwrap();
        let vault = postcard::to_allocvec(&Vec::<super::RealmVaultRecord>::new()).unwrap();
        let email = postcard::to_allocvec(&None::<super::RealmEmailProfile>).unwrap();
        let secrets = postcard::to_allocvec(&Vec::<super::SecretRecord>::new()).unwrap();
        let plugins = postcard::to_allocvec(&Vec::<super::PublishedPlugin>::new()).unwrap();
        let installs = postcard::to_allocvec(&Vec::<super::PluginInstall>::new()).unwrap();
        let policy = postcard::to_allocvec(&BTreeMap::<Feature, FeatureMode>::new()).unwrap();
        let policyless = current[..current.len() - policy.len()].to_vec();
        let installless = policyless[..policyless.len() - installs.len()].to_vec();
        let pluginless = installless[..installless.len() - plugins.len()].to_vec();
        let secretless = pluginless[..pluginless.len() - secrets.len()].to_vec();
        let vaultless = secretless[..secretless.len() - vault.len()].to_vec();
        let emailless = vaultless[..vaultless.len() - email.len()].to_vec();
        let replicaless = emailless[..emailless.len() - replicas.len()].to_vec();
        let featureless = replicaless[..replicaless.len() - features.len()].to_vec();
        let unfederated = featureless[..featureless.len() - federation.len()].to_vec();
        let one_missing = unfederated[..unfederated.len() - idle.len()].to_vec();
        let both_missing = one_missing[..one_missing.len() - catch_up.len()].to_vec();
        write(
            &path,
            REALM_CONFIG_KEYSPACE,
            vec![
                (b"old", both_missing),
                (b"newer", one_missing),
                (b"main", unfederated),
                (b"prior", featureless),
                (b"replicaless", replicaless),
                (b"secretless", secretless),
                (b"pluginless", pluginless),
                (b"installless", installless),
                (b"policyless", policyless),
                (b"vaultless", vaultless),
                (b"emailless", emailless),
                (b"new", current.clone()),
            ],
        );

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        assert_eq!(
            (output.realm_configs_scanned, output.realm_configs_rewritten),
            (12, 11)
        );
        let rows = read(&path, REALM_CONFIG_KEYSPACE);
        assert_eq!(rows[b"new".as_slice()], current);
        assert_eq!(rows[b"pluginless".as_slice()], current);
        assert_eq!(rows[b"installless".as_slice()], current);
        assert_eq!(rows[b"policyless".as_slice()], current);
        assert_eq!(rows[b"replicaless".as_slice()], current);
        assert_eq!(rows[b"secretless".as_slice()], current);
        assert_eq!(rows[b"vaultless".as_slice()], current);
        assert_eq!(rows[b"emailless".as_slice()], current);
        assert_eq!(rows[b"main".as_slice()], current);
        assert_eq!(rows[b"prior".as_slice()], current);
        let migrated = RealmConfigDocument::from_bytes(&rows[b"old".as_slice()]).unwrap();
        assert_eq!(migrated.compute.catch_up_ms, CATCH_UP_MS);
        assert_eq!(migrated.compute.session_idle_ms, IDLE_AFTER_MS);
        let newer = RealmConfigDocument::from_bytes(&rows[b"newer".as_slice()]).unwrap();
        assert_eq!(newer.compute.catch_up_ms, CATCH_UP_MS);
        assert_eq!(newer.compute.session_idle_ms, IDLE_AFTER_MS);

        let again = migrate_output(path.to_str().unwrap()).unwrap();
        assert_eq!(again.realm_configs_rewritten, 0);
    }

    #[test]
    fn fails_unknown_row() {
        // A row that decodes with neither shape names its keyspace and key
        // rather than being skipped.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        write(
            &path,
            FAMILY_RECORD_KEYSPACE,
            vec![(b"bad", vec![0xff, 0xff, 0xff])],
        );

        let error = migrate_output(path.to_str().unwrap()).unwrap_err();

        assert!(error.to_string().contains(FAMILY_RECORD_KEYSPACE));
        assert!(error.to_string().contains(&hex::encode(b"bad")));
    }

    pub(super) fn node_state(path: &Path) {
        use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
        use aruna_core::structs::identity::node_state::{
            BootOrigin, PersistedNodeIdentity, PersistedNodeState, PersistedNodeStatus,
        };

        let state = PersistedNodeState {
            boot_origin: BootOrigin::Onboarded,
            status: PersistedNodeStatus::PendingOnboarding,
            realm_id: REALM,
            net_secret_key: [11u8; 32],
            onboarding_phase: None,
            onboarding_sync_ticket: None,
            identity: PersistedNodeIdentity::User {
                owner: aruna_core::user::id::UserId::nil(REALM),
            },
        };
        // Only the node_state row holds the identity; another row that decodes must not win.
        let other = PersistedNodeState {
            net_secret_key: [99u8; 32],
            ..state.clone()
        };
        write(
            path,
            NODE_STATE_KEYSPACE,
            vec![
                (b"another", postcard::to_allocvec(&other).unwrap()),
                (b"node_state", postcard::to_allocvec(&state).unwrap()),
            ],
        );
    }

    #[test]
    fn refuses_missing_sync() {
        use crate::explorer::ExplorerError;
        use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
        use aruna_core::structs::identity::node_layout::{LAYOUT_NUMBER, LAYOUT_ROW};

        // A named sync store that is missing or holds no store stops the run unmarked.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        let database = path.to_str().unwrap();
        node_state(&path);
        let named = temp.path().join("sync");
        let error = migrate_stores(database, Some(named.as_path()), false).unwrap_err();
        assert!(matches!(error, ExplorerError::Refused(_)), "{error}");
        assert!(!named.exists(), "a refused run creates no store");
        std::fs::create_dir(&named).unwrap();
        let error = migrate_stores(database, Some(named.as_path()), false).unwrap_err();
        assert!(matches!(error, ExplorerError::Refused(_)), "{error}");
        assert_eq!(std::fs::read_dir(&named).unwrap().count(), 0);
        assert!(!read(&path, NODE_STATE_KEYSPACE).contains_key(LAYOUT_ROW));

        // The store at the named folder is migrated; the default folder is not looked at.
        drop(irokle::FjallStorage::open(&named).unwrap());
        let output = migrate_stores(database, Some(named.as_path()), false).unwrap();
        assert_eq!(output.sync_path, Some(named.display().to_string()));
        assert_eq!(output.layout_after, Some(LAYOUT_NUMBER));
        assert!(!path.join("document-sync").exists());

        // Without a name, a missing default folder is a node that never opened its store.
        let other = temp.path().join("other");
        node_state(&other);
        let output = migrate_output(other.to_str().unwrap()).unwrap();
        assert_eq!(output.sync_path, None);
        assert_eq!(output.layout_after, Some(LAYOUT_NUMBER));
    }

    #[cfg(unix)]
    #[test]
    fn refuses_dangling_link() {
        use crate::explorer::ExplorerError;
        use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
        use aruna_core::structs::identity::node_layout::LAYOUT_ROW;

        // The default folder links to a volume that is not mounted: its store is not absent.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let volume = temp.path().join("volume");
        std::os::unix::fs::symlink(&volume, path.join("document-sync")).unwrap();

        let error = migrate_output(path.to_str().unwrap()).unwrap_err();

        assert!(matches!(error, ExplorerError::Refused(_)), "{error}");
        assert!(!volume.exists(), "a refused run creates no store");
        assert!(!read(&path, NODE_STATE_KEYSPACE).contains_key(LAYOUT_ROW));
    }

    #[test]
    fn finished_needs_sync() {
        use crate::explorer::ExplorerError;
        use aruna_core::keyspaces::{NODE_STATE_KEY, NODE_STATE_KEYSPACE};
        use aruna_core::structs::identity::node_layout::LAYOUT_ROW;
        use aruna_core::structs::identity::node_state::{PersistedNodeState, PersistedNodeStatus};

        // A node opens its sync store before it finishes its first start, so a finished node
        // without one has lost it: the run stops unmarked.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let rows = read(&path, NODE_STATE_KEYSPACE);
        let mut state: PersistedNodeState = postcard::from_bytes(&rows[NODE_STATE_KEY]).unwrap();
        state.status = PersistedNodeStatus::Complete;
        let finished = postcard::to_allocvec(&state).unwrap();
        write(&path, NODE_STATE_KEYSPACE, vec![(NODE_STATE_KEY, finished)]);

        let error = migrate_output(path.to_str().unwrap()).unwrap_err();

        assert!(matches!(error, ExplorerError::Refused(_)), "{error}");
        assert!(
            !path.join("document-sync").exists(),
            "a refused run creates no store"
        );
        assert!(!read(&path, NODE_STATE_KEYSPACE).contains_key(LAYOUT_ROW));
    }

    /// A joining node's state at `path`, stopped in onboarding `phase`.
    fn joining_node(path: &Path, phase: aruna_core::onboarding::OnboardingPhase) {
        use aruna_core::keyspaces::{NODE_STATE_KEY, NODE_STATE_KEYSPACE};
        use aruna_core::structs::identity::node_state::PersistedNodeState;

        node_state(path);
        let rows = read(path, NODE_STATE_KEYSPACE);
        let mut state: PersistedNodeState = postcard::from_bytes(&rows[NODE_STATE_KEY]).unwrap();
        state.onboarding_phase = Some(phase);
        let joining = postcard::to_allocvec(&state).unwrap();
        write(path, NODE_STATE_KEYSPACE, vec![(NODE_STATE_KEY, joining)]);
    }

    #[test]
    fn joining_needs_sync() {
        use super::info_topics::cursor_key;
        use crate::explorer::ExplorerError;
        use aruna_core::document_apply::cursor::AppliedCursor;
        use aruna_core::keyspaces::{APPLIED_OPS_KEYSPACE, NODE_STATE_KEYSPACE};
        use aruna_core::onboarding::OnboardingPhase;
        use aruna_core::structs::identity::node_layout::{LAYOUT_NUMBER, LAYOUT_ROW};

        // The join applied realm documents from its store on a named volume, then stopped
        // waiting for placement: its phase is still the first one.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        let database = path.to_str().unwrap();
        joining_node(&path, OnboardingPhase::Bootstrapped);
        let cursor = cursor_key(&irokle::TopicId::hash(b"realm-config"));
        let applied = postcard::to_allocvec(&AppliedCursor::default()).unwrap();
        write(
            &path,
            APPLIED_OPS_KEYSPACE,
            vec![(cursor.as_slice(), applied)],
        );
        let named = temp.path().join("sync");
        drop(irokle::FjallStorage::open(&named).unwrap());

        let error = migrate_stores(database, None, false).unwrap_err();
        assert!(matches!(error, ExplorerError::Refused(_)), "{error}");
        assert!(
            !path.join("document-sync").exists(),
            "a refused run creates no store"
        );
        assert!(!read(&path, NODE_STATE_KEYSPACE).contains_key(LAYOUT_ROW));

        let output = migrate_stores(database, Some(named.as_path()), false).unwrap();
        assert_eq!(output.sync_path, Some(named.display().to_string()));
        assert_eq!(output.layout_after, Some(LAYOUT_NUMBER));
    }

    #[test]
    fn fetched_needs_sync() {
        use crate::explorer::ExplorerError;
        use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
        use aruna_core::onboarding::OnboardingPhase;
        use aruna_core::structs::identity::node_layout::LAYOUT_ROW;

        // The later join phase alone shows that the realm documents arrived through the store.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        joining_node(&path, OnboardingPhase::CoreDocumentsFetched);

        let error = migrate_stores(path.to_str().unwrap(), None, false).unwrap_err();

        assert!(matches!(error, ExplorerError::Refused(_)), "{error}");
        assert!(
            !path.join("document-sync").exists(),
            "a refused run creates no store"
        );
        assert!(!read(&path, NODE_STATE_KEYSPACE).contains_key(LAYOUT_ROW));
    }

    #[test]
    fn early_join_migrates() {
        use aruna_core::onboarding::OnboardingPhase;
        use aruna_core::structs::identity::node_layout::LAYOUT_NUMBER;

        // A join that stopped before its sync applied anything may have no store at all.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        joining_node(&path, OnboardingPhase::Bootstrapped);

        let output = migrate_stores(path.to_str().unwrap(), None, false).unwrap();

        assert_eq!(output.sync_path, None);
        assert_eq!(output.layout_after, Some(LAYOUT_NUMBER));
        assert!(!path.join("document-sync").exists());
    }

    #[test]
    fn refuses_other_database() {
        use crate::explorer::ExplorerError;
        use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
        use aruna_core::structs::identity::node_layout::LAYOUT_ROW;

        // A named folder with another database, as the metadata store, gets no sync keyspace.
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let other = temp.path().join("store");
        write(&other, "graphs", vec![(b"graph", vec![1, 2, 3])]);

        let named = Some(other.as_path());
        let error = migrate_stores(path.to_str().unwrap(), named, false).unwrap_err();

        assert!(matches!(error, ExplorerError::Refused(_)), "{error}");
        let names: Vec<String> = {
            let db = OptimisticTxDatabase::builder(&other).open().unwrap();
            let names = db.list_keyspace_names().into_iter();
            names.map(|name| String::from(&*name)).collect()
        };
        assert_eq!(names, ["graphs"]);
        assert_eq!(read(&other, "graphs").len(), 1);
        assert!(!read(&path, NODE_STATE_KEYSPACE).contains_key(LAYOUT_ROW));
    }

    #[test]
    fn seals_plain_secrets() {
        use aruna_core::credential_encryption::{CredentialEncryptionKey, open_bytes};
        use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
        use aruna_core::structs::execution::source_connector::SourceConnectorSecret;
        use aruna_core::structs::identity::node_layout::LAYOUT_ROW;
        use std::collections::HashMap;

        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let plain = SourceConnectorSecret::new(
            Ulid::from_bytes([1u8; 16]),
            HashMap::from([("token".to_string(), "canary-61d0".to_string())]),
            std::time::SystemTime::UNIX_EPOCH,
        )
        .unwrap()
        .to_bytes()
        .unwrap();
        write(
            &path,
            CONNECTOR_SECRET_KEYSPACE,
            vec![(b"row", plain.clone()), (b"junk", vec![0xff; 3])],
        );

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        // An unreadable row is reported and kept, and the readable one is still sealed.
        assert_eq!((output.secrets_scanned, output.secrets_sealed), (2, 1));
        assert_eq!(output.secrets_skipped.len(), 1);
        assert!(output.secrets_skipped[0].starts_with(CONNECTOR_SECRET_KEYSPACE));
        assert_eq!(
            read(&path, CONNECTOR_SECRET_KEYSPACE)[b"junk".as_slice()],
            vec![0xff; 3]
        );
        let sealed = &read(&path, CONNECTOR_SECRET_KEYSPACE)[b"row".as_slice()];
        assert!(!sealed.windows(11).any(|window| window == b"canary-61d0"));
        let key = CredentialEncryptionKey::derive(&[11u8; 32]);
        let aad = aruna_storage::storage::sealing::row_aad(CONNECTOR_SECRET_KEYSPACE, b"row");
        assert_eq!(open_bytes(&key, sealed, &aad).unwrap(), plain);
        // The unopened secret keeps the old layout number and fails the command.
        assert_eq!(output.layout_after, None);
        assert!(!read(&path, NODE_STATE_KEYSPACE).contains_key(LAYOUT_ROW));
        assert!(matches!(
            check_output(&output),
            Err(CliError::SkippedSecrets(1))
        ));
        let again = migrate_output(path.to_str().unwrap()).unwrap();
        assert_eq!((again.secrets_sealed, again.secrets_skipped.len()), (0, 1));
        assert_eq!(again.layout_after, None);
        assert!(matches!(
            check_output(&again),
            Err(CliError::SkippedSecrets(1))
        ));
    }

    #[test]
    fn moves_vault_secrets() {
        use aruna_core::credential_encryption::{CredentialEncryptionKey, seal_bytes};
        use aruna_core::keyspaces::{
            BACKEND_SECRET_KEYSPACE, NODE_STATE_KEYSPACE, SOURCE_SECRET_KEYSPACE,
        };
        use aruna_core::structs::execution::source_connector::SourceConnectorSecret;
        use aruna_core::structs::identity::node_layout::{
            LAYOUT_NUMBER, LAYOUT_ROW, encode_layout,
        };
        use aruna_core::structs::storage::group_backend::GroupStorageSecret;
        use std::collections::HashMap;

        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let (source_id, backend_id) = (Ulid::from_bytes([1u8; 16]), Ulid::from_bytes([2u8; 16]));
        let config = HashMap::from([("token".to_string(), "canary-7e21".to_string())]);
        let epoch = std::time::SystemTime::UNIX_EPOCH;
        let source = SourceConnectorSecret::new(source_id, config.clone(), epoch).unwrap();
        let backend = GroupStorageSecret {
            backend_id,
            secret_config: config,
            updated_at: epoch,
        };
        // The source row is still plain; the backend row is sealed with the S3 credential key.
        let backend_key = backend_id.to_bytes();
        let aad = aruna_storage::storage::sealing::row_aad(BACKEND_SECRET_KEYSPACE, &backend_key);
        let credential = CredentialEncryptionKey::derive(&[11u8; 32]);
        let sealed = seal_bytes(
            &credential,
            &backend.to_bytes().unwrap(),
            &aad,
            rand::random::<[u8; 24]>(),
        )
        .unwrap();
        let source_key = source_id.to_bytes();
        let source_rows = vec![
            (source_key.as_slice(), source.to_bytes().unwrap()),
            (b"junk".as_slice(), vec![0xff; 3]),
        ];
        write(&path, SOURCE_SECRET_KEYSPACE, source_rows);
        write(&path, BACKEND_SECRET_KEYSPACE, vec![(&backend_key, sealed)]);
        let older = encode_layout(LAYOUT_NUMBER - 1).to_vec();
        write(
            &path,
            NODE_STATE_KEYSPACE,
            vec![(LAYOUT_ROW, older.clone())],
        );

        let output = migrate_output(path.to_str().unwrap()).unwrap();

        assert_eq!((output.vault_scanned, output.vault_moved), (3, 2));
        assert_eq!(output.secrets_skipped.len(), 1);
        // The unopened secret keeps the older layout number and fails the command.
        assert_eq!(output.layout_after, Some(LAYOUT_NUMBER - 1));
        assert_eq!(read(&path, NODE_STATE_KEYSPACE)[LAYOUT_ROW], older);
        assert!(matches!(
            check_output(&output),
            Err(CliError::SkippedSecrets(1))
        ));
        assert_eq!(read(&path, SOURCE_SECRET_KEYSPACE).len(), 1);
        assert!(read(&path, BACKEND_SECRET_KEYSPACE).is_empty());
        let vault = read(&path, NODE_VAULT_KEYSPACE);
        let key = NodeVaultKey::derive(&[11u8; 32]);
        let opened = |entry: aruna_core::node::vault::VaultEntry| {
            let row = &vault[&entry.key()];
            assert!(!row.windows(11).any(|window| window == b"canary-7e21"));
            key.open(entry, row).unwrap().expose().to_vec()
        };
        let source_entry = SourceConnectorSecret::vault_entry(source_id);
        let backend_entry = GroupStorageSecret::vault_entry(backend_id);
        assert_eq!(opened(source_entry), source.to_bytes().unwrap());
        assert_eq!(opened(backend_entry), backend.to_bytes().unwrap());
        let again = migrate_output(path.to_str().unwrap()).unwrap();
        assert_eq!((again.vault_scanned, again.vault_moved), (1, 0));
    }
}
