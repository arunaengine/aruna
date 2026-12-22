//! Tries every storage fault inside creating a bucket and inside deleting one whose object
//! left a delete trail.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::path::Path;

use aruna_core::effects::StorageEffect;
use aruna_core::keyspaces::{
    BUCKET_CREATION_KEYSPACE, DELETE_TRAIL_KEYSPACE, EVENT_JOURNAL_KEYSPACE, NODE_STATS_KEYSPACE,
    NOTIFICATION_OUTBOX_KEYSPACE, REPLICATION_OBLIGATION_KEYSPACE, S3_BUCKET_KEYSPACE,
    USAGE_STATS_KEYSPACE,
};
use aruna_core::structs::execution::notification::{NotificationKind, NotificationOutboxRecord};
use aruna_core::structs::storage::usage::{DIRTY_GLOBAL_KEY, dirty_group_key};
use aruna_core::types::Key;
use aruna_p2p::NetHandle;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::explore::{Scenario, assert_sound};
use aruna_runner::testing::{blob_over, seed_access, test_context};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_test_harness::s3::bucket_info;
use aruna_test_harness::staging::create_test_bucket;

use super::create::CreateBucketOperation;
use super::delete::DeleteBucketOperation;
use super::list::{ListBucketsInput, ListBucketsOperation};
use crate::s3::object::delete::{DeleteObjectInput, DeleteObjectOperation};
use crate::tests::loopback::own_net;
use crate::tests::objects::{
    BUCKET, KEY, SECRET, group, head_version, node, owner, realm, store_object, stored,
    sweep_blobs, unsettled,
};

/// Another bucket of the group, which no change of the first one touches.
const OTHER: &str = "untouched";

/// One change of a bucket on a node that announces its copies over `net`.
struct Case {
    change: Change,
    net: NetHandle,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Change {
    Create,
    /// Deletes an empty bucket that held an object once; its group's one member is told.
    Delete,
}

/// The key spaces with a row that names the bucket in its key.
fn naming(context: &DriverContext) -> BTreeSet<&'static str> {
    let names = |key: &[u8]| {
        key.windows(BUCKET.len())
            .any(|part| part == BUCKET.as_bytes())
    };
    (MemoryStorage::rows(&context.storage_handle).into_keys())
        .filter(|(_, key)| names(key))
        .map(|(space, _)| space)
        .collect()
}

/// The buckets whose deletion a notice waits to tell a member of the group.
fn notices(context: &DriverContext) -> Vec<String> {
    let rows = stored(context, NOTIFICATION_OUTBOX_KEYSPACE);
    (rows.values())
        .map(|value| postcard::from_bytes::<NotificationOutboxRecord>(value).unwrap())
        .map(|notice| match notice.record.kind {
            NotificationKind::BucketDeleted { bucket, .. } => bucket,
            other => format!("{other:?}"),
        })
        .collect()
}

impl Case {
    async fn new(change: Change) -> Self {
        let net = own_net(SECRET, realm()).await;
        Self { change, net }
    }
}

impl Scenario for Case {
    async fn context(&self, storage: StorageHandle, files: &Path) -> DriverContext {
        DriverContext {
            net_handle: Some(self.net.clone()),
            ..blob_over(&test_context(storage), files, self.net.clone()).await
        }
    }

    async fn seed(&self, context: &DriverContext) {
        seed_access(context, (realm(), group(), node()), "/denied").await;
        create_test_bucket(context, group(), owner(), OTHER).await;
        if self.change == Change::Delete {
            create_test_bucket(context, group(), owner(), BUCKET).await;
            store_object(context).await;
            let delete = DeleteObjectOperation::new(DeleteObjectInput {
                bucket: BUCKET.to_string(),
                key: KEY.to_string(),
                version_id: head_version(context),
                group_id: group(),
                realm_id: realm(),
                node_id: node(),
                deleted_by: owner(),
            });
            drive(delete, context).await.unwrap();
            sweep_blobs(context).await;
            assert_eq!(stored(context, DELETE_TRAIL_KEYSPACE).len(), 1);
        }
        // What the seeds announced is taken, so every such row left comes from the change.
        for space in [
            NODE_STATS_KEYSPACE,
            REPLICATION_OBLIGATION_KEYSPACE,
            EVENT_JOURNAL_KEYSPACE,
        ] {
            let rows = stored(context, space).into_keys();
            let clear = StorageEffect::BatchDelete {
                deletes: rows.map(|key| (space, Key::from(key))).collect(),
                txn_id: None,
            };
            context.storage_handle.send_storage_effect(clear).await;
        }
    }

    async fn act(&self, context: &DriverContext) -> Result<(), String> {
        let bucket = BUCKET.to_string();
        match self.change {
            Change::Create => {
                let create = CreateBucketOperation::new(bucket, bucket_info(group(), owner()));
                let created = drive(create.mapped(), context).await;
                created.map(|_| ()).map_err(|error| error.to_string())
            }
            Change::Delete => {
                let delete = DeleteBucketOperation::new(bucket);
                let deleted = drive(delete.purge_notices(Some((node(), realm()))), context).await;
                deleted.map_err(|error| error.to_string())
            }
        }
    }

    async fn recover(&self, context: &DriverContext) {
        sweep_blobs(context).await;
    }

    async fn check(
        &self,
        context: &DriverContext,
        files: &Path,
        acknowledged: bool,
    ) -> Vec<String> {
        let mut problems = Vec::new();
        let list = ListBucketsOperation::new(ListBucketsInput {
            group_id: group(),
            prefix: None,
            continuation_token: None,
            max_buckets: None,
        });
        let listed = drive(list, context).await.unwrap().buckets;
        let names: Vec<_> = listed.iter().map(|(name, _)| name.as_str()).collect();
        let exists = names == [BUCKET, OTHER];
        if !exists && names != [OTHER] {
            problems.push(format!("the group lists {names:?}"));
        }
        let deletes = self.change == Change::Delete;
        let changed = exists != deletes;
        if acknowledged && !changed {
            problems.push(format!("the acknowledged change left {names:?}"));
        }

        // A bucket has these rows and a deleted one leaves none, its delete trail included.
        let mut wanted = BTreeSet::new();
        if exists {
            wanted.extend([
                S3_BUCKET_KEYSPACE,
                BUCKET_CREATION_KEYSPACE,
                USAGE_STATS_KEYSPACE,
            ]);
            wanted.extend(deletes.then_some(DELETE_TRAIL_KEYSPACE));
        }
        let naming = naming(context);
        if naming != wanted {
            problems.push(format!("{naming:?} name the bucket, not {wanted:?}"));
        }
        let told = notices(context);
        let owed: Vec<_> = (deletes && changed).then_some(BUCKET).into_iter().collect();
        if told != owed {
            problems.push(format!("notices for {told:?} wait, not for {owed:?}"));
        }
        let marked: BTreeSet<_> = stored(context, NODE_STATS_KEYSPACE).into_keys().collect();
        let mut markers = BTreeSet::new();
        if changed {
            markers.extend([DIRTY_GLOBAL_KEY.to_vec(), dirty_group_key(group())]);
        }
        if marked != markers {
            problems.push("the changed counters are not the ones to publish".to_string());
        }
        problems.extend(unsettled(context, files).await);
        problems
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn creating_survives_faults() {
    assert_sound(&Case::new(Change::Create).await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleting_survives_faults() {
    assert_sound(&Case::new(Change::Delete).await).await;
}
