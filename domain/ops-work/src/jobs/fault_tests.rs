//! Tries every storage fault inside submitting a job, with and without an idempotency key: a
//! queued import that claims its upload, and an execution its family holder schedules.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::path::Path;

use aruna_core::job_request::{SubmissionScope, SubmitJobError, SubmitJobResult};
use aruna_core::keyspaces::{
    ACTIVE_USER_KEYSPACE, ADMISSION_QUOTA_KEYSPACE, DEADLINE_INDEX_KEYSPACE, DEDUP_INDEX_KEYSPACE,
    FAMILY_ALIAS_KEYSPACE, FAMILY_OUTBOX_KEYSPACE, FAMILY_PROJECTION_KEYSPACE,
    FAMILY_PRUNE_KEYSPACE, FAMILY_RECORD_KEYSPACE, JOB_INDEX_KEYSPACE, JOB_KEYSPACE,
    ROCRATE_UPLOAD_KEYSPACE, SCHEDULE_INDEX_KEYSPACE, WITNESS_DEADLINE_KEYSPACE,
};
use aruna_core::structs::execution::job::identity::{DUE_INDEX_PREFIX, JobId, JobState};
use aruna_core::structs::execution::job::input::{
    ImportMetadataTarget, ImportRoCrateSource, ImportRoCrateSpec, ImportRoCrateTarget,
    RoCrateLimits, RoCrateUploadRecord, upload_key,
};
use aruna_core::structs::execution::job::local::WorkspaceMode;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use aruna_core::time::unix_timestamp_millis;
use aruna_p2p::NetHandle;
use aruna_p2p::config::NetConfig;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::explore::{Scenario, assert_sound};
use aruna_runner::testing::{local_net, test_context};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use ulid::Ulid;

use super::drain::{DrainJobsOperation, DrainTimerOperation, JobClassBudget};
use super::import::upload::tests::upload_record;
use super::import::upload_store::WriteUploadOperation;
use super::lifecycle::admit::here::AcceptedSubmission;
use super::lifecycle::outbox::timers::FamilyTimerOperation;
use super::lifecycle::submit_external::{ExternalSubmission, SubmitExternalOperation};
use super::lifecycle::witness::WitnessDrainOperation;
use super::node_inputs::{ingress_node, witness_node};
use super::runtime_steps::{LeasePageOperation, RecoverJobOperation};
use super::store::list_jobs::ListJobsOperation;
use super::submit::local::SubmitLocalOperation;
use crate::tests::records::{REALM, node, payload, secret, store_config, user, user_auth};

const KEY: &str = "one-key";
/// Long after the first deadline of an admitted execution.
const LATER_MS: u64 = 24 * 60 * 60 * 1000;

/// One import into this node's queue, from an upload it claims.
struct Import {
    key: Option<&'static str>,
}

/// One execution this node admits as the only holder of its family.
struct Execution {
    key: Option<&'static str>,
    /// Signs the records; it keeps its rows in a store of its own.
    net: NetHandle,
    /// The time of every submission; each recovery runs at one later time, so a deadline it
    /// moves ahead stays ahead.
    now_ms: u64,
}

fn upload_id() -> Ulid {
    Ulid::from_bytes([3; 16])
}

/// The stored rows of `space`, read past the store's calls.
fn rows(context: &DriverContext, space: &str) -> BTreeMap<Vec<u8>, Vec<u8>> {
    (MemoryStorage::rows(&context.storage_handle).into_iter())
        .filter(|((stored, _), _)| *stored == space)
        .map(|((_, key), value)| (key.to_vec(), value.to_vec()))
        .collect()
}

/// The spaces that hold another number of rows than named, and the transactions left open.
fn miscounted(context: &DriverContext, spaces: &[(&'static str, usize)]) -> Vec<String> {
    let mut problems = Vec::new();
    for (space, wanted) in spaces {
        let found = rows(context, space).len();
        if found != *wanted {
            problems.push(format!("{space} holds {found} rows instead of {wanted}"));
        }
    }
    let open = context.storage_handle.pending_transactions();
    if open > 0 {
        problems.push(format!("{open} transactions stay open"));
    }
    problems
}

/// The user's jobs as the list shows them.
async fn listed(context: &DriverContext) -> Vec<(JobId, JobState)> {
    let list = ListJobsOperation::new(user(), None, 10, |_| true);
    let (jobs, _) = drive(list, context).await.unwrap();
    jobs.iter().map(|job| (job.job_id, job.state)).collect()
}

async fn seed_realm(context: &DriverContext) {
    let mut config = RealmConfigDocument::new(REALM, Vec::new(), 1);
    config.ensure_node(node(1), RealmNodeKind::Server);
    config.seed_default_placement();
    config.seed_job_control(node(1), 0);
    config.snapshot_candidate_map();
    store_config(&context.storage_handle, &config).await;
}

impl Import {
    async fn submit(&self, context: &DriverContext) -> Result<SubmitJobResult, SubmitJobError> {
        let spec = ImportRoCrateSpec {
            auth_context: user_auth(),
            source: ImportRoCrateSource::Upload {
                upload_id: upload_id(),
            },
            target: ImportRoCrateTarget {
                bucket: "target".to_string(),
                prefix: "crate".to_string(),
            },
            metadata: ImportMetadataTarget {
                group_id: Ulid::from_bytes([4; 16]),
                path: "crate".to_string(),
                public: false,
            },
            limits: RoCrateLimits::default(),
            document_id: Ulid::from_bytes([5; 16]),
        };
        let (key, now_ms) = (self.key.map(str::to_string), unix_timestamp_millis());
        let serving = Some((node(1), REALM));
        let submit = SubmitLocalOperation::rocrate_import(spec, node(1), key, serving, now_ms);
        drive(submit, context).await
    }
}

impl Scenario for Import {
    async fn context(&self, storage: StorageHandle, _files: &Path) -> DriverContext {
        test_context(storage)
    }

    async fn seed(&self, context: &DriverContext) {
        seed_realm(context).await;
        let upload = upload_record(user(), upload_id(), u64::MAX);
        let stored = drive(WriteUploadOperation::new(upload), context).await;
        assert!(stored.is_ok());
    }

    async fn act(&self, context: &DriverContext) -> Result<(), String> {
        let submitted = self.submit(context).await;
        submitted.map(|_| ()).map_err(|error| error.to_string())
    }

    async fn recover(&self, context: &DriverContext) {
        let now_ms = unix_timestamp_millis();
        let (leased, _) = drive(LeasePageOperation::new(None), context).await.unwrap();
        for job_id in leased {
            let recover = RecoverJobOperation::new(job_id, now_ms);
            drive(recover, context).await.unwrap();
        }
        let timer = DrainTimerOperation::new(now_ms);
        drive(timer, context).await.unwrap();
    }

    async fn check(
        &self,
        context: &DriverContext,
        _files: &Path,
        acknowledged: bool,
    ) -> Vec<String> {
        let mut problems = Vec::new();
        let before = listed(context).await;
        let jobs = rows(context, JOB_KEYSPACE).len();
        if jobs != before.len() || jobs > 1 || (acknowledged && jobs == 0) {
            problems.push(format!("{jobs} jobs are stored, {before:?} are listed"));
        }
        let keyed = |jobs| if self.key.is_some() { jobs } else { 0 };
        let mut wanted = vec![
            (JOB_INDEX_KEYSPACE, jobs),
            (SCHEDULE_INDEX_KEYSPACE, jobs),
            (ACTIVE_USER_KEYSPACE, jobs),
            (DEDUP_INDEX_KEYSPACE, keyed(jobs)),
        ];
        problems.extend(miscounted(context, &wanted));
        let stored = rows(context, ROCRATE_UPLOAD_KEYSPACE);
        let upload = &stored[&upload_key(upload_id()).to_vec()];
        let upload: RoCrateUploadRecord = postcard::from_bytes(upload).unwrap();
        let claimed = upload.claimed_by;
        if claimed != before.first().map(|(job_id, _)| *job_id) {
            problems.push(format!("the upload is claimed by {claimed:?}"));
        }

        // The client asks again under its key and gets the one job.
        if self.key.is_some() {
            match self.submit(context).await {
                Ok(again) => {
                    let known = before.first().map(|(job_id, _)| *job_id);
                    if known.is_some_and(|job_id| job_id != again.job_id)
                        || again.created == (jobs == 1)
                    {
                        problems.push(format!("the repeated key answers {again:?}"));
                    }
                }
                Err(error) => problems.push(format!("the repeated key is refused: {error}")),
            }
            for (_, count) in &mut wanted {
                *count = 1;
            }
            problems.extend(miscounted(context, &wanted));
        }
        // The queue hands out exactly the listed job.
        let due = rows(context, SCHEDULE_INDEX_KEYSPACE);
        if !due.keys().all(|key| key.starts_with(DUE_INDEX_PREFIX)) {
            problems.push("a job nobody claimed holds a lease".to_string());
        }
        let queued: Vec<_> = (listed(context).await.into_iter())
            .map(|(job_id, _)| job_id)
            .collect();
        let budget = JobClassBudget {
            in_process: 4,
            external: 4,
        };
        let drain = DrainJobsOperation::new(node(1), budget, unix_timestamp_millis());
        let claimed = drive(drain, context).await.unwrap().claimed;
        let claimed: Vec<_> = claimed.iter().map(|job| job.job_id).collect();
        if claimed != queued {
            problems.push(format!("the queue hands out {claimed:?}, not {queued:?}"));
        }
        problems
    }
}

impl Execution {
    async fn new(key: Option<&'static str>) -> Self {
        let config = NetConfig {
            secret_key: Some(secret(1)),
            realm_id: REALM,
            ..local_net()
        };
        Self {
            key,
            net: NetHandle::new(config, MemoryStorage::open()).await.unwrap(),
            now_ms: unix_timestamp_millis(),
        }
    }

    async fn submit(&self, context: &DriverContext) -> Result<AcceptedSubmission, SubmitJobError> {
        let submission = ExternalSubmission {
            spec: payload(),
            created_by: user(),
            scope: match self.key {
                Some(key) => SubmissionScope::Keyed(key.to_string()),
                None => SubmissionScope::Unkeyed(Ulid::from_bytes([6; 16])),
            },
            workspace_mode: WorkspaceMode::None,
            workspace_bucket: None,
            retention_ms: 60_000,
            auth_token: None,
        };
        let node = ingress_node(context.node_and_realm(), BTreeMap::new(), self.now_ms);
        drive(SubmitExternalOperation::new(submission, node), context).await
    }
}

impl Scenario for Execution {
    async fn context(&self, storage: StorageHandle, _files: &Path) -> DriverContext {
        DriverContext {
            net_handle: Some(self.net.clone()),
            ..test_context(storage)
        }
    }

    async fn seed(&self, context: &DriverContext) {
        seed_realm(context).await;
    }

    async fn act(&self, context: &DriverContext) -> Result<(), String> {
        let submitted = self.submit(context).await;
        submitted.map(|_| ()).map_err(|error| error.to_string())
    }

    /// No backend runs the job, so its round stores the launch budget and moves the deadline
    /// ahead; the outbox has no other holder to offer a record to.
    async fn recover(&self, context: &DriverContext) {
        let holder = witness_node(context.node_and_realm(), BTreeMap::new(), BTreeMap::new());
        let witness = WitnessDrainOperation::new(holder, self.now_ms + LATER_MS);
        drive(witness, context).await.unwrap();
        let outbox = FamilyTimerOperation::new(REALM, node(1));
        drive(outbox, context).await.unwrap();
    }

    async fn check(
        &self,
        context: &DriverContext,
        _files: &Path,
        acknowledged: bool,
    ) -> Vec<String> {
        let mut problems = Vec::new();
        let before = listed(context).await;
        let jobs = before.len();
        if jobs > 1 || (acknowledged && jobs == 0) {
            problems.push(format!("{before:?} are listed"));
        }
        let wanted = |jobs| {
            [
                (JOB_KEYSPACE, jobs),
                (JOB_INDEX_KEYSPACE, jobs),
                // The spec, the claim and the launch budget of the one family.
                (FAMILY_RECORD_KEYSPACE, 3 * jobs),
                // The slot of the family and a due row for each of its two writes.
                (FAMILY_PRUNE_KEYSPACE, 3 * jobs),
                (FAMILY_ALIAS_KEYSPACE, jobs),
                (FAMILY_PROJECTION_KEYSPACE, jobs),
                (ADMISSION_QUOTA_KEYSPACE, jobs),
                (WITNESS_DEADLINE_KEYSPACE, jobs),
                (DEADLINE_INDEX_KEYSPACE, jobs),
                (FAMILY_OUTBOX_KEYSPACE, 0),
            ]
        };
        problems.extend(miscounted(context, &wanted(jobs)));
        if before.iter().any(|(_, state)| *state != JobState::Queued) {
            problems.push(format!("{before:?} wait for a backend"));
        }
        if self.key.is_some() {
            match self.submit(context).await {
                Ok(again) => {
                    let known = before.first().map(|(job_id, _)| *job_id);
                    if known.is_some_and(|job_id| job_id != again.job_id)
                        || again.created == (jobs == 1)
                    {
                        problems.push(format!("the repeated key answers {again:?}"));
                    }
                }
                Err(error) => problems.push(format!("the repeated key is refused: {error}")),
            }
            self.recover(context).await;
            problems.extend(miscounted(context, &wanted(1)));
        }
        problems
    }
}

#[tokio::test]
async fn importing_survives_faults() {
    assert_sound(&Import { key: None }).await;
}

#[tokio::test]
async fn keyed_import_survives() {
    assert_sound(&Import { key: Some(KEY) }).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn executing_survives_faults() {
    assert_sound(&Execution::new(None).await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keyed_execution_survives() {
    assert_sound(&Execution::new(Some(KEY)).await).await;
}
