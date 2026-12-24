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
                key_space: RELATIONSHIP_OUT_KEYSPACE,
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
            JsonBody(request),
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
            JsonBody(DeleteImpactRequest {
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

    #[test]
    fn marker_keeps_key() {
        // A key of a file may look like a sealed marker, but only a marker comes without an id.
        let key = "~_workspace_export_2026_12_24_unprocessed_measurements_backup".to_string();
        assert!(is_sealed(&key));
        let marker = (Some(key), Some(Ulid::from_bytes([1; 16])));
        let opened = open_marker(marker.0.clone(), marker.1);
        assert_eq!(opened.ok(), Some(marker));
    }

    #[tokio::test]
    async fn hides_denied_keys() {
        // Keys below a denied folder are neither counted nor named by a marker, and the pages
        // still pass over more of them than one page reads.
        use aruna_core::keyspaces::{BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE, UPLOAD_KEYSPACE};
        use aruna_core::structs::identity::auth::PathRestriction;
        use aruna_core::structs::storage::blob::{
            BackendRef, BlobHeadKey, BlobVersion, CurrentVersionPointer, VersionKey,
        };
        use aruna_core::structs::storage::multipart::{MultipartUpload, MultipartUploadStatus};

        let node = node_state().await;
        let user_id = node.owner.user_id;
        let hidden = (0..=MAX_PREFLIGHT_LIMIT).map(|index| format!("secret/{index:04}"));
        let shown = ["a.txt", "z.txt"].map(str::to_string);
        let mut writes = Vec::new();
        for (index, key) in shown.into_iter().chain(hidden).enumerate() {
            let id = Ulid::from_parts(1, index as u128);
            let version_key = VersionKey::new(BUCKET, key.clone(), id).to_bytes().unwrap();
            let version = BlobVersion::deleted(SystemTime::UNIX_EPOCH, user_id);
            let head_key = BlobHeadKey::new(BUCKET, key.clone()).to_bytes().unwrap();
            let head = CurrentVersionPointer::new(id).to_bytes().unwrap();
            let upload = MultipartUpload {
                upload_id: id,
                backend: BackendRef::node_default(),
                storage_class: None,
                bucket: BUCKET.to_string(),
                key,
                group_id: node.group_id,
                created_by: user_id,
                created_at: SystemTime::UNIX_EPOCH,
                status: MultipartUploadStatus::Open,
                checksum_hint: None,
                metadata: Default::default(),
                placement_policies: Vec::new(),
                subject_generation: 0,
                completing_since_ms: None,
                backend_upload: None,
                encryption: None,
            };
            for (space, key, value) in [
                (
                    BLOB_VERSIONS_KEYSPACE,
                    version_key,
                    version.to_bytes().unwrap(),
                ),
                (BLOB_HEAD_KEYSPACE, head_key, head),
                (
                    UPLOAD_KEYSPACE,
                    id.to_bytes().to_vec(),
                    upload.to_bytes().unwrap(),
                ),
            ] {
                writes.push((space, key.into(), value.into()));
            }
        }
        let write = StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        };
        let storage = &node.state.get_ctx().storage_handle;
        let event = storage.send_storage_effect(write).await;
        assert!(matches!(
            event,
            Event::Storage(StorageEvent::BatchWriteResult { .. })
        ));

        let (realm_id, node_id) = (node.state.get_realm_id(), node.state.get_node_id());
        let path = bucket_permission_path(realm_id, node.group_id, node_id, BUCKET);
        let rule = |pattern: String, permission| PathRestriction {
            pattern,
            permission,
        };
        let mut member = node.owner.clone();
        member.path_restrictions = Some(vec![
            rule(path.clone(), Permission::READ),
            rule(format!("{path}/**"), Permission::READ),
            rule(format!("{path}/secret/**"), Permission::DENY),
        ]);
        let mut request = DeletionPreflightRequest {
            scope: PurgeScopeRequest::Bucket {
                bucket: BUCKET.to_string(),
            },
            limit: Some(1),
            version_key_marker: None,
            version_id_marker: None,
            multipart_key_marker: None,
            multipart_upload_marker: None,
        };
        let (mut versions, mut uploads) = ((0, true), (0, true));
        while versions.1 || uploads.1 {
            let (_, Json(page)) = deletion_preflight(
                State(node.state.clone()),
                RealmAuth(member.clone()),
                Extension(None),
                JsonBody(request.clone()),
            )
            .await
            .unwrap();
            let next = page.truncation;
            for name in [&next.next_version_key, &next.next_multipart_key] {
                assert!(
                    !name.as_ref().is_some_and(|name| name.contains("secret")),
                    "a marker names {name:?}"
                );
            }
            if versions.1 {
                versions = (
                    versions.0 + page.counts.delete_markers,
                    next.versions_truncated,
                );
            }
            if uploads.1 {
                uploads = (
                    uploads.0 + page.counts.open_multipart_uploads,
                    next.multipart_uploads_truncated,
                );
            }
            request.version_key_marker = next.next_version_key;
            request.version_id_marker = next.next_version_marker;
            request.multipart_key_marker = next.next_multipart_key;
            request.multipart_upload_marker = next.next_multipart_marker;
        }
        assert_eq!((versions.0, uploads.0), (2, 2));
    }

    #[tokio::test]
    async fn hides_link_targets() {
        // A link to a target the caller may not read is neither counted nor named by a marker,
        // here as the last of the versions one call reads.
        use crate::tests::distributed::{hidden_link, write, write_link};
        use aruna_core::keyspaces::{BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE};
        use aruna_core::structs::storage::blob::{
            BlobHeadKey, BlobVersion, CurrentVersionPointer, VersionKey,
        };
        let node = node_state().await;
        let markers = (2..MAX_PREFLIGHT_LIMIT).map(|index| format!("a/{index:04}"));
        for key in markers.chain(["c.txt".to_string()]) {
            let id = Ulid::generate();
            let version = BlobVersion::deleted(SystemTime::UNIX_EPOCH, node.owner.user_id);
            let at = VersionKey::new(BUCKET, key.clone(), id).to_bytes().unwrap();
            let version = version.to_bytes().unwrap();
            write(&node.state, BLOB_VERSIONS_KEYSPACE, at, version).await;
            let at = BlobHeadKey::new(BUCKET, key).to_bytes().unwrap();
            let head = CurrentVersionPointer::new(id).to_bytes().unwrap();
            write(&node.state, BLOB_HEAD_KEYSPACE, at, head).await;
        }
        write_link(&node, "a/open", node.group_id).await;
        hidden_link(&node, "b.txt").await;

        let (mut counted, mut named) = ((0, 0), Vec::new());
        let mut marker = (None, None);
        loop {
            let request = DeletionPreflightRequest {
                scope: PurgeScopeRequest::Bucket {
                    bucket: BUCKET.to_string(),
                },
                limit: None,
                version_key_marker: marker.0.take(),
                version_id_marker: marker.1.take(),
                multipart_key_marker: None,
                multipart_upload_marker: None,
            };
            let (_, Json(page)) = deletion_preflight(
                State(node.state.clone()),
                RealmAuth(node.owner.clone()),
                Extension(None),
                JsonBody(request),
            )
            .await
            .unwrap();
            counted.0 += page.counts.current_heads;
            counted.1 += page.counts.delete_markers;
            let next = page.truncation;
            marker = (next.next_version_key, next.next_version_marker);
            named.extend(marker.0.clone());
            if !next.versions_truncated {
                break;
            }
        }
        let link_named = named.iter().any(|key| key == "b.txt");
        let read = (counted, named.len(), link_named);
        assert_eq!(read, ((1, MAX_PREFLIGHT_LIMIT as u64 - 1), 1, false));

        // The preview of the same deletion does not list it either.
        for (filter, listed) in [("a/open", 1), ("b.txt", 0)] {
            let request = DeleteImpactRequest {
                kind: "bucket".to_string(),
                key: String::new(),
                limit: None,
                after: None,
                filter: Some(filter.to_string()),
            };
            let Json(page) = delete_preview(
                State(node.state.clone()),
                RealmAuth(node.owner.clone()),
                axum::extract::Path(BUCKET.to_string()),
                JsonBody(request),
            )
            .await
            .unwrap();
            assert_eq!(page.items.len(), listed, "{filter}");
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
