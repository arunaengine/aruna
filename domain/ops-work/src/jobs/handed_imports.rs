//! Runs the imports a former coordinator handed over as jobs of this node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::job::input::{
    JobPayload, StagingJobCheckpoint, StagingJobSpec,
};
use aruna_core::structs::execution::job::local::GLOBAL_DEDUP_PREFIX;
use aruna_core::structs::storage::blob::BucketIdentity;
use aruna_core::types::{Key, Value};
use thiserror::Error;

use super::JOB_RETENTION_MS;
use super::records::pages::ServingNode;
use super::store::mutation_error::JobMutationError;
use super::store::store_call::RowBatch;
use super::submit::local::HandedJobOperation;
use aruna_core::job_request::{SubmitJobError, SubmitJobResult};
use aruna_ops_data::distribution::imports::{Kept, KeptStart};

/// Handed over imports could not start, or their row could not follow.
#[derive(Debug, Error, PartialEq)]
pub enum StartKeptError {
    #[error(transparent)]
    Io(#[from] IoError),
    #[error(transparent)]
    Encoding(#[from] postcard::Error),
    #[error(transparent)]
    Submit(#[from] SubmitJobError),
    #[error("handed over imports not kept: {0}")]
    NotKept(#[source] JobMutationError),
    #[error("handed over imports not dropped: {0}")]
    NotDropped(#[source] JobMutationError),
}

#[derive(Debug, PartialEq)]
enum StartStep {
    Handed,
    Kept,
    Dropped,
}

/// Runs each fetched job here as its own job from its handed position. A started job leaves
/// the row at once, so a later pass starts only what is left.
#[derive(Debug, PartialEq)]
pub struct StartKeptOperation {
    key: Key,
    kept: Kept,
    bucket: BucketIdentity,
    serving: ServingNode,
    now_ms: u64,
    step: StartStep,
}

type StartNext = Result<Next<()>, StartKeptError>;

impl StartKeptOperation {
    pub fn new(start: KeptStart, serving: ServingNode, now_ms: u64) -> Self {
        Self {
            key: Key::from(start.key),
            kept: start.kept,
            bucket: start.bucket.identity(),
            serving,
            now_ms,
            step: StartStep::Handed,
        }
    }

    fn next_job(&mut self) -> StartNext {
        let Some((local, _)) = self.serving else {
            return Ok(Next::Done(()));
        };
        let Some((spec, resume)) = self.kept.ready.first().cloned() else {
            self.step = StartStep::Dropped;
            let row = (NODE_STATE_KEYSPACE, self.key.clone());
            return Ok(Next::Call(IoCall::child(RowBatch::delete(vec![row]))));
        };
        let spec = StagingJobSpec {
            bucket_identity: self.bucket,
            ..spec
        };
        let dedup = self.dedup_key(&spec, resume.as_ref());
        self.step = StartStep::Handed;
        let handed = HandedJobOperation::new(
            spec,
            resume,
            local,
            JOB_RETENTION_MS,
            (self.serving, self.now_ms),
        )
        .with_dedup(dedup);
        Ok(Next::Call(IoCall::child(handed)))
    }

    /// Stable dedup key for the head of `ready`, so a retry after a crash joins that job. An ended
    /// job gives its key free, for the range may come back with another import of the same files.
    fn dedup_key(&self, spec: &StagingJobSpec, resume: Option<&StagingJobCheckpoint>) -> Vec<u8> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"aruna/handed-import/v1");
        hasher.update(self.key.as_ref());
        hasher.update(&(self.kept.ready.len() as u64).to_be_bytes());
        hasher.update(&JobPayload::Staging(spec.clone()).plan_digest());
        if let Ok(bytes) = postcard::to_allocvec(&resume) {
            hasher.update(&bytes);
        }
        let mut key = Vec::with_capacity(GLOBAL_DEDUP_PREFIX.len() + 14 + 32);
        key.extend_from_slice(GLOBAL_DEDUP_PREFIX);
        key.extend_from_slice(b"handed-import/");
        key.extend_from_slice(hasher.finalize().as_bytes());
        key
    }

    fn keep_rest(&mut self) -> StartNext {
        self.kept.ready.remove(0);
        let value = postcard::to_allocvec(&self.kept)?;
        let row = (NODE_STATE_KEYSPACE, self.key.clone(), Value::from(value));
        self.step = StartStep::Kept;
        let write = RowBatch::write(Ok(vec![row]));
        Ok(Next::Call(IoCall::child(write)))
    }
}

impl Operation for StartKeptOperation {
    type Output = ();
    type Error = StartKeptError;

    /// Only the one range pass of this node works off the row.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> StartNext {
        self.next_job()
    }

    fn next(&mut self, result: IoResult) -> StartNext {
        match self.step {
            StartStep::Handed => {
                result.child::<SubmitJobResult, SubmitJobError>()??;
                self.keep_rest()
            }
            StartStep::Kept => {
                let kept = result.child::<(), JobMutationError>()?;
                kept.map_err(StartKeptError::NotKept)?;
                self.next_job()
            }
            StartStep::Dropped => {
                let dropped = result.child::<(), JobMutationError>()?;
                dropped.map_err(StartKeptError::NotDropped)?;
                Ok(Next::Done(()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::SystemTime;

    use aruna_core::calls::ChildOutcome;
    use aruna_core::id::NodeId;
    use aruna_core::structs::execution::job::identity::JobId;
    use aruna_core::structs::execution::staging::StagingStrategy;
    use aruna_core::structs::identity::auth::AuthContext;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::user::id::UserId;
    use ulid::Ulid;

    use super::*;

    const REALM: RealmId = RealmId([1u8; 32]);

    fn node(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    fn identity() -> BucketIdentity {
        (Ulid::nil(), SystemTime::UNIX_EPOCH, UserId::nil(REALM))
    }

    fn spec() -> StagingJobSpec {
        StagingJobSpec {
            auth_context: AuthContext {
                user_id: UserId::local(Ulid::from_bytes([2u8; 16]), REALM),
                realm_id: REALM,
                path_restrictions: None,
                session: None,
            },
            group_id: Ulid::from_bytes([3u8; 16]),
            node_id: node(4),
            connector_id: Ulid::from_bytes([5u8; 16]),
            bucket: "bucket".to_string(),
            bucket_identity: identity(),
            strategy: StagingStrategy::Reference,
            items: Vec::new(),
            prefixes: Vec::new(),
            checksum_manifest: None,
            table: None,
            mirrors: Vec::new(),
        }
    }

    /// The row with `jobs` ready to start; `Kept` encodes as its fields in order.
    fn kept(jobs: usize) -> Kept {
        let ready: Vec<(StagingJobSpec, Option<StagingJobCheckpoint>)> =
            (0..jobs).map(|_| (spec(), None)).collect();
        let row = (node(6), Vec::<JobId>::new(), ready);
        let bytes = postcard::to_allocvec(&row).expect("the row encodes");
        postcard::from_bytes(&bytes).expect("the row decodes")
    }

    fn start(jobs: usize, serving: ServingNode) -> StartKeptOperation {
        StartKeptOperation {
            key: Key::from(vec![7u8]),
            kept: kept(jobs),
            bucket: identity(),
            serving,
            now_ms: 5,
            step: StartStep::Handed,
        }
    }

    fn serving() -> ServingNode {
        Some((node(1), REALM))
    }

    fn child<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn started() -> IoResult {
        child(Ok::<_, SubmitJobError>(SubmitJobResult {
            job_id: JobId::from_bytes([8u8; 16]),
            created: true,
        }))
    }

    fn stored() -> IoResult {
        child(Ok::<_, JobMutationError>(()))
    }

    fn is_child(next: &StartNext) -> bool {
        matches!(next, Ok(Next::Call(IoCall::Child(_))))
    }

    // A node without a network has nothing to start and keeps the row.
    #[test]
    fn offline_keeps_row() {
        let mut operation = start(1, None);
        assert_eq!(operation.first(), Ok(Next::Done(())));
    }

    // Each started job leaves the row before the next one starts, and the empty row goes.
    #[test]
    fn jobs_leave_row() {
        let mut operation = start(2, serving());
        assert!(is_child(&operation.first()));
        assert!(is_child(&operation.next(started())));
        assert_eq!(operation.step, StartStep::Kept);
        assert_eq!(operation.kept.ready.len(), 1);
        assert!(is_child(&operation.next(stored())));
        assert_eq!(operation.step, StartStep::Handed);
        assert!(is_child(&operation.next(started())));
        assert!(is_child(&operation.next(stored())));
        assert_eq!(operation.step, StartStep::Dropped);
        assert_eq!(operation.next(stored()), Ok(Next::Done(())));
    }

    // A job that cannot start stays in the row for the next pass.
    #[test]
    fn failed_start_stays() {
        let mut operation = start(1, serving());
        operation.first().unwrap();
        let refused = child(Err::<SubmitJobResult, _>(SubmitJobError::DocumentMissing));
        assert_eq!(
            operation.next(refused),
            Err(StartKeptError::Submit(SubmitJobError::DocumentMissing))
        );
        assert_eq!(operation.kept.ready.len(), 1);
    }

    // A row that cannot follow ends the pass with what could not be written.
    #[test]
    fn row_failures_named() {
        let down = || JobMutationError::Storage("down".to_string());
        let failed = || child(Err::<(), _>(down()));
        let mut operation = start(1, serving());
        operation.first().unwrap();
        operation.next(started()).unwrap();
        let error = operation.next(failed()).unwrap_err();
        assert_eq!(error, StartKeptError::NotKept(down()));

        let mut operation = start(0, serving());
        assert!(is_child(&operation.first()));
        let error = operation.next(failed()).unwrap_err();
        assert_eq!(error, StartKeptError::NotDropped(down()));
    }

    // Retrying a handed row after a crash before `keep_rest` joins the queued job instead of
    // starting a second one, while two identical entries in one row still start two jobs.
    #[tokio::test]
    async fn retry_joins_job() {
        use aruna_core::document::DocumentTarget;
        use aruna_core::effects::StorageEffect;
        use aruna_core::keyspaces::JOB_KEYSPACE;
        use aruna_core::structs::identity::auth::Actor;
        use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
        use aruna_runner::driver::drive;
        use aruna_runner::testing::test_context;
        use aruna_storage::storage::memory::MemoryStorage;

        let ctx = test_context(MemoryStorage::open());
        let mut config = RealmConfigDocument::new(REALM, Vec::new(), 1);
        config.ensure_node(node(1), RealmNodeKind::Server);
        config.seed_default_placement();
        config.seed_job_control(node(1), 0);
        config.snapshot_candidate_map();
        let actor = Actor {
            node_id: node(1),
            user_id: UserId::nil(REALM),
            realm_id: REALM,
        };
        let target = DocumentTarget::RealmConfig { realm_id: REALM };
        let value = config.to_bytes(&actor).expect("config encodes");
        ctx.storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: target.storage_keyspace(),
                key: target.storage_key(),
                value: value.into(),
                txn_id: None,
            })
            .await;

        let count_jobs = || {
            MemoryStorage::rows(&ctx.storage_handle)
                .into_keys()
                .filter(|(space, _)| *space == JOB_KEYSPACE)
                .count()
        };
        drive(start(1, serving()), &ctx).await.unwrap();
        assert_eq!(count_jobs(), 1);
        drive(start(1, serving()), &ctx).await.unwrap();
        assert_eq!(count_jobs(), 1);

        let mut pair = start(2, serving());
        pair.key = Key::from(vec![8u8]);
        drive(pair, &ctx).await.unwrap();
        assert_eq!(count_jobs(), 3);

        // An ended job gives its key free, so a later handover of the same files runs again.
        let (spec, _) = start(1, serving()).kept.ready.remove(0);
        assert!(!JobPayload::Staging(spec).dedup_until_prune());
    }
}
