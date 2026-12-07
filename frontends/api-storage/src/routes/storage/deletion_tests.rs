//! Tests that deletion preflight reports the sync relationships a purge would touch.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::auth::RealmAuth;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::RELATIONSHIP_OUT_KEYSPACE;
use aruna_core::structs::identity::auth::NodeCapabilities;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::replication::ArunaArn;
use aruna_core::structs::sync_relationship::{
    SyncMode, SyncRelationship, SyncState, SyncStatusSnapshot, sync_relationship_key,
};
use aruna_runner::driver::DriverContext;
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_storage::storage::memory::MemoryStorage;
use std::time::SystemTime;

#[tokio::test]
async fn preflight_discloses_cleanup() {
    let storage = MemoryStorage::open();
    storage.open_vault(aruna_core::node::vault::NodeVaultKey::random());
    let realm_id = RealmId::from_bytes(
        ed25519_dalek::SigningKey::from_bytes(&[7u8; 32])
            .verifying_key()
            .to_bytes(),
    );
    let local_node = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
    let remote_node = iroh::SecretKey::from_bytes(&[9u8; 32]).public();
    let state = ServerState::new(
        Arc::new(DriverContext {
            storage_handle: storage.clone(),
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        }),
        realm_id,
        local_node,
        NodeCapabilities::user_node(realm_id).unwrap(),
        false,
        None,
        JobsRuntime::new(),
    )
    .await;
    let relationship = SyncRelationship {
        id: Ulid::from_bytes([3u8; 16]),
        source: ArunaArn::s3_bucket(realm_id, local_node, "bucket").unwrap(),
        target: ArunaArn::s3_bucket(realm_id, remote_node, "replica").unwrap(),
        mode: SyncMode::Continuous,
        reference_handling: Default::default(),
        reference_serving: false,
        replicate_deletes: true,
        created_by: aruna_core::user::id::UserId::nil(realm_id),
        created_at: SystemTime::UNIX_EPOCH,
        state: SyncState::Enabled,
        status: SyncStatusSnapshot::default(),
    };
    assert!(matches!(
        storage
            .send_storage_effect(StorageEffect::Write {
                key_space: RELATIONSHIP_OUT_KEYSPACE.to_string(),
                key: sync_relationship_key("bucket", relationship.id).into(),
                value: relationship.to_bytes().unwrap().into(),
                txn_id: None,
            })
            .await,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));

    let disclosed = list_sync_effects(&state, "bucket").await.unwrap();

    assert_eq!(disclosed.len(), 1);
    assert_eq!(disclosed[0].relationship_id, relationship.id.to_string());
    assert_eq!(disclosed[0].direction, "outgoing");
    assert_eq!(
        disclosed[0].action,
        "remove_local_relationship_and_repair_remote_mirror"
    );
    assert!(!disclosed[0].blocker);
}

mod coverage {
    use super::*;
    use crate::tests::distributed::{BUCKET, Node, distribute, node_state};

    async fn preflight(node: &Node, auth: &AuthContext) -> ServerResult<DeletionPreflightResponse> {
        let request = DeletionPreflightRequest {
            scope: PurgeScopeRequest::Bucket {
                bucket: BUCKET.to_string(),
            },
            limit: None,
            version_key_marker: None,
            version_id_marker: None,
            multipart_key_marker: None,
            multipart_upload_marker: None,
        };
        let (_, Json(answer)) = deletion_preflight(
            State(node.state.clone()),
            RealmAuth(auth.clone()),
            Extension(Some(ValidatedBearer::new_for_test("caller-token"))),
            Json(request),
        )
        .await?;
        Ok(answer)
    }

    #[tokio::test]
    async fn live_namespace_blocks() {
        use crate::routes::storage::writes::{WriteObjectInput, store_text};
        use crate::tests::distributed::{bucket_info, write};
        use aruna_core::keyspaces::TABLE_BUCKET_KEYSPACE;
        use aruna_core::structs::storage::table_bucket::{TableBucket, bucket_key, namespace_key};

        let node = node_state().await;
        let namespace = WriteObjectInput {
            bucket: BUCKET.into(),
            key: namespace_key("lab"),
            text: "{}".into(),
            content_type: None,
            node_id: None,
        };
        store_text(
            &node.state,
            &node.owner,
            &bucket_info(node.group_id, None),
            namespace,
            Default::default(),
        )
        .await
        .unwrap();
        let table = TableBucket {
            incarnation: 1,
            created_at_ms: 0,
            created_by: node.owner.user_id,
        };
        write(
            &node.state,
            TABLE_BUCKET_KEYSPACE,
            bucket_key(BUCKET),
            table.to_bytes().unwrap(),
        )
        .await;
        let preview = delete_preview(
            State(node.state.clone()),
            RealmAuth(node.owner.clone()),
            axum::extract::Path(BUCKET.into()),
            Json(DeleteImpactRequest {
                kind: "bucket".into(),
                key: String::new(),
                limit: None,
                after: None,
                filter: None,
            }),
        )
        .await
        .unwrap_err();
        for error in [preflight(&node, &node.owner).await.unwrap_err(), preview] {
            assert!(
                matches!(error, ServerError::Refused(StatusCode::CONFLICT, "table_bucket", ref reason)
                if reason.contains("live namespace") && !reason.contains("lab")),
                "{error:?}"
            );
        }
    }

    /// An ordinary bucket's references are not evaluated; a distributed bucket asks the set's
    /// postings on the metadata nodes.
    #[tokio::test]
    async fn preflight_covers_set() {
        let node = node_state().await;
        let ordinary = preflight(&node, &node.owner).await.unwrap();
        assert_eq!(ordinary.reference_coverage.index_freshness, "not_evaluated");
        assert!(
            ordinary
                .reference_coverage
                .hidden_references_exist
                .is_none()
        );

        distribute(&node.state, node.group_id, BUCKET).await;
        let distributed = preflight(&node, &node.owner).await.unwrap();
        let coverage = distributed.reference_coverage;
        assert_eq!(coverage.excluded, vec!["hash_only_references".to_string()]);
        assert_eq!(coverage.index_freshness, "current");
        assert_eq!(coverage.hidden_references_exist, Some(false));
        assert!(distributed.linked_datasets.is_empty());
        assert!(matches!(
            preflight(&node, &node.stranger).await,
            Err(ServerError::Forbidden)
        ));
    }
}
