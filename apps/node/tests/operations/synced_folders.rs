//! Tests device folder sync in both directions, plus conflicts and refused remote bindings.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::convergence::HANG_CAP;
use crate::topology;

use aruna_core::structs::storage::format::Compression;
use std::time::SystemTime;

use crate::convergence::wait_for_convergence;
use aruna::tasks::incoming::folder_pass::{reconcile_folder, reconcile_folders};
use aruna_api::routes::device::dto::{EntryStateName, entry_view};
use aruna_clock::testing::poll_until;
use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, REALM_CONFIG_KEYSPACE, REPLICATION_OBLIGATION_KEYSPACE,
};
use aruna_core::metadata::AuthToken;
use aruna_core::metadata::protocol::MetadataTransportMessage;
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::RealmNodeKind;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::origin::{UploadClient, VersionOrigin};
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_core::structs::storage::routing::RoutingSnapshot;
use aruna_core::structs::synced_folder::{
    ActionKind, ActionOutcome, ActionScope, EntryState, FolderMode, FolderState, ORIGIN_DEVICE_TAG,
    RemoteBinding, SyncBase, SyncPull, SyncPullAck, SyncPullStatus, SyncRefusal, SyncedFolder,
};
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_ops_data::device::sync::ReconcileFolderError;
use aruna_ops_data::device::sync::actions::{
    ApplyActionInput, ExpectedEntry, apply_action, pending_version,
};
use aruna_ops_data::device::sync::folders::bind::{
    bind_folder as reserve_folder, create_realm_bucket, finish_binding,
};
use aruna_ops_data::device::sync::folders::reads::{
    list_entries, list_folders, list_transfers, read_bound,
};
use aruna_ops_data::device::sync::folders::unbind::unbind_folder;
use aruna_ops_data::device::sync::folders::{
    BindFolderInput, FolderError, RealmBucketInput, set_folder_state,
};
use aruna_ops_data::device::sync::outbox::{drain_sync_outbox, local_origin};
use aruna_ops_data::device::sync::repository::{SyncUpload, UploadState, upload_entry};
use aruna_ops_data::metadata::serve::forwards::needs_view;
use aruna_ops_data::metadata::serve::{ServeNode, ServeRequestOperation};
use aruna_ops_data::s3::bucket::create::CreateBucketOperation;
use aruna_ops_data::s3::bucket::delete::DeleteBucketOperation;
use aruna_ops_data::s3::object::delete::{DeleteObjectInput, DeleteObjectOperation};
use aruna_ops_data::s3::object::get::{GetObjectInput, GetObjectOperation};
use aruna_ops_data::s3::object::head::{HeadObjectInput, HeadObjectOperation};
use aruna_ops_data::s3::object::put::{PutObjectConfig, PutObjectInput, PutObjectOperation};
use aruna_ops_data::s3::object::versions::{ListVersionsInput, ListVersionsOperation};
use aruna_ops_data::staging::offer::list::ListOffersOperation;
use aruna_ops_data::staging::offer::run::offer_directory;
use aruna_ops_data::staging::offered_directory::{OfferDirectoryInput, OfferedDirectoryError};
use aruna_ops_data::transfer::origin::ReadOriginOperation;
use aruna_runner::driver::{DriverContext, drive, node_routing};
use futures_util::StreamExt;
use topology::{TestResult, Topology, read_group_auth, read_realm_config, wait_until, write};
use ulid::Ulid;

const MANAGEMENT_NODES: usize = 2;
const USER_NODES: usize = 1;
const REPLICATION_FACTOR: u32 = 1;
const REMOTE_BUCKET: &str = "lab-data";

/// Binds a folder as the device API does: reserves it, then confirms its realm bucket under the
/// folder's pass scope.
#[expect(
    clippy::result_large_err,
    reason = "test helper returning the operation's own error type"
)]
async fn bind_folder(
    context: &std::sync::Arc<DriverContext>,
    input: BindFolderInput,
) -> Result<aruna_core::structs::synced_folder::SyncedFolder, FolderError> {
    let folder_id = drive(reserve_folder(input), context).await?.folder_id;
    drive(finish_binding(folder_id), context).await
}

fn body(bytes: &'static [u8]) -> BackendStream<Result<bytes::Bytes, StreamError>> {
    BackendStream::new(tokio_util::io::ReaderStream::new(bytes))
}

/// Waits until the realm has pulled every queued upload.
async fn await_uploads(realm: &Topology) -> TestResult<()> {
    let device = realm.user_node();
    wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
        "the device never published its queued uploads",
        || async {
            drive(
                drain_sync_outbox(device.context.node_and_realm()),
                &device.context,
            )
            .await?;
            Ok(drive(list_transfers(), &device.context).await?.len())
        },
    )
    .await
}

/// Waits until the realm node's replication drain has taken every live obligation.
async fn await_drained(context: &DriverContext) -> TestResult<()> {
    wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
        "a committed pull never woke the replication drain",
        || async {
            let scan = StorageEffect::Iter {
                key_space: REPLICATION_OBLIGATION_KEYSPACE,
                prefix: None,
                start: None,
                limit: 1,
                txn_id: None,
            };
            match context.storage_handle.send_storage_effect(scan).await {
                Event::Storage(StorageEvent::IterResult { values, .. }) => Ok(values.len()),
                other => Err(format!("the obligation scan failed: {other:?}").into()),
            }
        },
    )
    .await
}

async fn create_bucket(
    context: &DriverContext,
    group_id: GroupId,
    user_id: UserId,
) -> TestResult<()> {
    drive(
        CreateBucketOperation::new(
            REMOTE_BUCKET.to_string(),
            BucketInfo {
                group_id,
                created_at: SystemTime::now(),
                created_by: user_id,
                cors_configuration: None,
                storage_routing: Vec::new(),
                placement_policies: Vec::new(),
                placement_policy_generation: 0,
                compression: Compression::Off,
                distribution: None,
            },
        ),
        context,
    )
    .await?;
    Ok(())
}

async fn put_object(
    realm: &Topology,
    context: &DriverContext,
    group_id: GroupId,
    key: &str,
    bytes: &'static [u8],
) -> TestResult<Ulid> {
    let node_id = context
        .net_handle
        .as_ref()
        .ok_or("the realm node needs a net handle")?
        .node_id();
    let result = drive(
        PutObjectOperation::new(PutObjectConfig {
            user_id: realm.user_id,
            group_id,
            realm_id: realm.realm_id,
            node_id,
            request: PutObjectInput {
                bucket: REMOTE_BUCKET.to_string(),
                key: key.to_string(),
                content_length: Some(bytes.len() as u64),
                body: Some(body(bytes)),
            },
            expected_checksums: Vec::new(),
            checksum_type: None,
            exists: false,
            version_source: None,
            preassigned_version_id: None,
            quota_ceiling: None,
            routing: RoutingSnapshot::single(group_id),
        }),
        context,
    )
    .await?;
    Ok(result.version_id)
}

async fn read_object(
    realm: &Topology,
    context: &DriverContext,
    group_id: GroupId,
    key: &str,
) -> TestResult<Vec<u8>> {
    let node_id = context
        .net_handle
        .as_ref()
        .ok_or("the realm node needs a net handle")?
        .node_id();
    let result = drive(
        GetObjectOperation::new(GetObjectInput {
            bucket: REMOTE_BUCKET.to_string(),
            key: key.to_string(),
            version_id: None,
            range: None,
            group_id,
            user_identity: realm.user_id,
            realm_id: realm.user_id.realm_id,
            node_id,
        }),
        context,
    )
    .await?;
    let mut bytes = Vec::new();
    let mut blob = result.blob.0;
    while let Some(chunk) = blob.next().await {
        bytes.extend_from_slice(&chunk?);
    }
    Ok(bytes)
}

async fn delete_object(
    realm: &Topology,
    context: &DriverContext,
    group_id: GroupId,
    key: &str,
) -> TestResult<()> {
    let node_id = context
        .net_handle
        .as_ref()
        .ok_or("the realm node needs a net handle")?
        .node_id();
    drive(
        DeleteObjectOperation::new(DeleteObjectInput {
            bucket: REMOTE_BUCKET.to_string(),
            key: key.to_string(),
            version_id: None,
            group_id,
            realm_id: realm.realm_id,
            node_id,
            deleted_by: realm.user_id,
        }),
        context,
    )
    .await?;
    Ok(())
}

async fn entry_of(
    context: &std::sync::Arc<DriverContext>,
    folder_id: Ulid,
    path: &str,
) -> TestResult<SyncBase> {
    let (entries, _) = drive(list_entries(folder_id, None, None), context).await?;
    entries
        .into_iter()
        .find(|(relative, _)| relative == path)
        .map(|(_, base)| base)
        .ok_or_else(|| format!("the folder has no entry for {path}").into())
}

/// The device without its task runtime. A bind through it wakes no background pass, so only
/// the test's own passes decide.
fn manual_context(context: &DriverContext) -> std::sync::Arc<DriverContext> {
    std::sync::Arc::new(DriverContext {
        task_handle: None,
        ..context.clone()
    })
}

/// A create-enabled binding of `root` to the realm node's bucket.
fn create_input(realm: &Topology, root: &std::path::Path, group_id: GroupId) -> BindFolderInput {
    BindFolderInput {
        folder_id: Ulid::generate(),
        root: root.to_string_lossy().to_string(),
        group_id,
        remote: RemoteBinding {
            node_id: realm.node(0).node_id(),
            bucket: REMOTE_BUCKET.to_string(),
            prefix: String::new(),
        },
        create_bucket: true,
        mode: FolderMode::TwoWay,
        propagate_deletes: true,
        realm_id: realm.realm_id,
        user_id: realm.user_id,
    }
}

/// A folder bound to the realm node's bucket. No pass has observed it yet.
async fn bind(
    realm: &Topology,
    root: &std::path::Path,
    group_id: GroupId,
) -> TestResult<aruna_core::structs::synced_folder::SyncedFolder> {
    let device = realm.user_node();
    let server = realm.node(0);
    let folder = bind_folder(
        &manual_context(&device.context),
        BindFolderInput {
            folder_id: Ulid::generate(),
            root: root.to_string_lossy().to_string(),
            group_id,
            remote: RemoteBinding {
                node_id: server.node_id(),
                bucket: REMOTE_BUCKET.to_string(),
                prefix: String::new(),
            },
            create_bucket: false,
            mode: FolderMode::TwoWay,
            propagate_deletes: true,
            realm_id: realm.realm_id,
            user_id: realm.user_id,
        },
    )
    .await?;
    Ok(folder)
}

/// A local file becomes a realm version, a realm object becomes a local file,
/// and a realm deletion leaves the local file exactly where it is.
#[tokio::test]
async fn syncs_both_directions() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    create_bucket(&server.context, group_id, realm.user_id).await?;

    let root = tempfile::tempdir()?;
    std::fs::write(root.path().join("note.txt"), b"from the device")?;
    let folder = bind(&realm, root.path(), group_id).await?;

    let plan = reconcile_folder(&device.context, &folder).await?;
    assert_eq!(plan.uploads, 1);
    await_uploads(&realm).await?;
    assert_eq!(
        read_object(&realm, &server.context, group_id, "note.txt").await?,
        b"from the device"
    );

    put_object(
        &realm,
        &server.context,
        group_id,
        "shared.txt",
        b"from the realm",
    )
    .await?;
    reconcile_folder(&device.context, &folder).await?;
    assert_eq!(
        std::fs::read(root.path().join("shared.txt"))?,
        b"from the realm"
    );

    delete_object(&realm, &server.context, group_id, "note.txt").await?;
    reconcile_folder(&device.context, &folder).await?;
    assert_eq!(
        std::fs::read(root.path().join("note.txt"))?,
        b"from the device",
        "a realm deletion must never remove the owner's file"
    );
    assert!(matches!(
        entry_of(&device.context, folder.folder_id, "note.txt")
            .await?
            .entry,
        EntryState::RemoteDeleted { .. }
    ));

    // Keeping the file publishes it again, although the realm took these bytes before.
    let keep = ApplyActionInput {
        folder_id: folder.folder_id,
        kind: ActionKind::KeepLocal,
        scope: ActionScope::Entry {
            relative: "note.txt".to_string(),
        },
        expected: None,
        actor: realm.user_id,
    };
    drive(
        apply_action(device.context.node_and_realm(), keep),
        &device.context,
    )
    .await?;
    await_uploads(&realm).await?;
    let published = read_object(&realm, &server.context, group_id, "note.txt").await?;
    assert_eq!(published, b"from the device");
    let plan = reconcile_folder(&device.context, &folder).await?;
    assert_eq!(
        (plan.uploads, plan.pending),
        (0, 0),
        "nothing is left to do"
    );
    Ok(())
}

/// Another person puts a new file where the owner's was deleted, before the owner keeps theirs. The
/// new file stays in the realm, and the owner is asked again instead of losing the kept one.
#[tokio::test]
async fn keep_spares_newer() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = &realm.node(0).context;
    create_bucket(server, group_id, realm.user_id).await?;
    let root = tempfile::tempdir()?;
    let file = root.path().join("note.txt");
    std::fs::write(&file, b"from the device")?;
    realm.hold_tasks(device.node_id()).await;
    let folder = bind(&realm, root.path(), group_id).await?;
    reconcile_folder(&device.context, &folder).await?;
    await_uploads(&realm).await?;
    delete_object(&realm, server, group_id, "note.txt").await?;
    reconcile_folder(&device.context, &folder).await?;

    let newer = b"from a colleague";
    put_object(&realm, server, group_id, "note.txt", newer).await?;
    let keep = ApplyActionInput {
        folder_id: folder.folder_id,
        kind: ActionKind::KeepLocal,
        scope: ActionScope::Entry {
            relative: "note.txt".to_string(),
        },
        expected: None,
        actor: realm.user_id,
    };
    let keep = apply_action(device.context.node_and_realm(), keep);
    drive(keep, &device.context).await?;
    await_uploads(&realm).await?;
    let published = read_object(&realm, server, group_id, "note.txt").await?;
    assert_eq!(published, newer);
    reconcile_folder(&device.context, &folder).await?;
    assert_eq!(std::fs::read(&file)?, b"from the device");
    let entry = entry_of(&device.context, folder.folder_id, "note.txt").await?;
    assert!(matches!(entry.entry, EntryState::PendingReplace { .. }));
    // The entry shows the version that waits, so the owner can name it to keep theirs over it.
    let waiting = pending_version(&entry.entry).map(|version| version.to_string());
    let shown = entry_view("note.txt".to_string(), entry).remote;
    assert!(waiting.is_some());
    assert_eq!(shown.and_then(|side| side.version_id), waiting);
    Ok(())
}

/// A folder marker is no file: the files below it arrive, and the marker stays in the realm.
#[tokio::test]
async fn skips_folder_markers() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    create_bucket(&server.context, group_id, realm.user_id).await?;
    let marker = b"";
    put_object(&realm, &server.context, group_id, "photos/", marker).await?;
    let photo = b"a picture";
    put_object(&realm, &server.context, group_id, "photos/a.jpg", photo).await?;

    let root = tempfile::tempdir()?;
    let folder = bind(&realm, root.path(), group_id).await?;
    reconcile_folder(&device.context, &folder).await?;
    let local = root.path().join("photos").join("a.jpg");
    assert_eq!(std::fs::read(local)?, photo);
    let plan = reconcile_folder(&device.context, &folder).await?;
    assert_eq!(plan.uploads, 0, "the device changed nothing");
    let kept = read_object(&realm, &server.context, group_id, "photos/").await?;
    assert_eq!(kept, marker);
    Ok(())
}

/// Gives the device and the group roles of the realm's user to `owner`, as an account merge does.
async fn merge_owner(realm: &Topology, group_id: GroupId, owner: UserId) -> TestResult<()> {
    let device = realm.user_node().node_id();
    for node in &realm.nodes {
        let actor = realm.actor(node);
        let mut config = read_realm_config(node, realm.realm_id).await?;
        config.ensure_node(device, RealmNodeKind::User { owner });
        let key = realm.realm_id.as_bytes().to_vec();
        write(node, REALM_CONFIG_KEYSPACE, key, config.to_bytes(&actor)?).await?;
        node.net.refresh_document_peers(&config).await?;
        let Some(bytes) = read_group_auth(node, group_id).await? else {
            continue;
        };
        let mut rules = GroupAuthorizationDocument::from_bytes(&bytes)?;
        for role in rules.roles.values_mut() {
            if role.assigned_users.remove(&realm.user_id) {
                role.assigned_users.insert(owner);
            }
        }
        let key = group_id.to_bytes().to_vec();
        write(node, AUTH_KEYSPACE, key, rules.to_bytes(&actor)?).await?;
    }
    Ok(())
}

/// A merge gives the device to another account; its folder keeps syncing in that name.
#[tokio::test]
async fn follows_merged_owner() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    create_bucket(&server.context, group_id, realm.user_id).await?;
    let root = tempfile::tempdir()?;
    let folder = bind(&realm, root.path(), group_id).await?;
    let remaining = UserId::local(Ulid::generate(), realm.realm_id);
    merge_owner(&realm, group_id, remaining).await?;

    std::fs::write(root.path().join("note.txt"), b"after the merge")?;
    let plan = reconcile_folder(&device.context, &folder).await?;
    assert_eq!(plan.uploads, 1);
    await_uploads(&realm).await?;
    assert_eq!(
        read_object(&realm, &server.context, group_id, "note.txt").await?,
        b"after the merge"
    );
    let stored = drive(read_bound(folder.folder_id), &device.context).await?;
    assert_eq!(stored.created_by, remaining);
    Ok(())
}

/// A pulled version and a pulled delete both wake continuous sync on the realm
/// node, so neither waits for an unrelated write.
#[tokio::test]
async fn wakes_replication_drain() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    create_bucket(&server.context, group_id, realm.user_id).await?;
    let root = tempfile::tempdir()?;
    std::fs::write(root.path().join("note.txt"), b"from the device")?;
    let folder = bind(&realm, root.path(), group_id).await?;

    reconcile_folder(&device.context, &folder).await?;
    await_uploads(&realm).await?;
    await_drained(&server.context).await?;

    std::fs::remove_file(root.path().join("note.txt"))?;
    assert_eq!(reconcile_folder(&device.context, &folder).await?.uploads, 1);
    await_uploads(&realm).await?;
    assert!(
        read_object(&realm, &server.context, group_id, "note.txt")
            .await
            .is_err(),
        "the local delete reached the realm"
    );
    await_drained(&server.context).await
}

/// What a realm node answers a device's forwarded pull request or poll, served as its inbound
/// shell serves it.
async fn served_pull(
    context: &std::sync::Arc<DriverContext>,
    peer: aruna_core::id::NodeId,
    request: MetadataTransportMessage,
) -> SyncPullStatus {
    let view = needs_view(&request);
    let serving = ServeNode {
        local: context.node_and_realm(),
        graph: context.graph_handle.is_some(),
        indexed: context.storage_handle.range_indexes().is_some(),
        metadata_bytes: u64::MAX,
        here: view.then(|| context.here()),
        routing: view.then(|| node_routing(context)),
    };
    let serve = ServeRequestOperation::new(peer, serving, request);
    match drive(serve, context.as_ref()).await {
        Ok((MetadataTransportMessage::ForwardedSyncPull { status }, _)) => status,
        other => panic!("unexpected pull answer: {other:?}"),
    }
}

/// Starts pulling one device version of `peer` and answers at once.
async fn accept_pull(
    context: &std::sync::Arc<DriverContext>,
    peer: aruna_core::id::NodeId,
    auth_token: AuthToken,
    pull: SyncPull,
) -> SyncPullStatus {
    let pull = Box::new(pull);
    let request = MetadataTransportMessage::ForwardSyncPull { auth_token, pull };
    served_pull(context, peer, request).await
}

/// Where the pull of one device version of `peer` stands on this node.
async fn pull_status(
    context: &std::sync::Arc<DriverContext>,
    peer: aruna_core::id::NodeId,
    auth_token: AuthToken,
    pull: &SyncPull,
) -> SyncPullStatus {
    let pull = Box::new(pull.clone());
    let request = MetadataTransportMessage::ForwardPullStatus { auth_token, pull };
    served_pull(context, peer, request).await
}

/// Polls an accepted pull until the realm node answers for good.
async fn pull_done(
    context: &std::sync::Arc<DriverContext>,
    peer: aruna_core::id::NodeId,
    token: &AuthToken,
    pull: &SyncPull,
    status: SyncPullStatus,
) -> TestResult<SyncPullAck> {
    let mut first = Some(status);
    let ended = poll_until(HANG_CAP, async || {
        let status = match first.take() {
            Some(status) => status,
            None => pull_status(context, peer, token.clone(), pull).await,
        };
        match status {
            SyncPullStatus::Done(ack) => Some(Ok(ack)),
            SyncPullStatus::Pending { .. } => None,
            other => Some(Err(
                format!("the pull ended without a version: {other:?}").into()
            )),
        }
    })
    .await;
    ended.unwrap_or_else(|| panic!("hang cap fired: `a sync pull never finished`"))
}

/// Two pulls of one device version released together run once, commit it once and answer
/// alike, as when a device asks again while its first pull still runs.
#[tokio::test]
async fn fences_overlapping_pulls() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    create_bucket(&server.context, group_id, realm.user_id).await?;
    let root = tempfile::tempdir()?;
    std::fs::write(root.path().join("note.txt"), b"from the device")?;
    let folder = bind(&realm, root.path(), group_id).await?;
    reconcile_folder(&device.context, &folder).await?;
    let upload = drive(list_transfers(), &device.context)
        .await?
        .pop()
        .ok_or("the file is queued")?;
    let pull = SyncPull {
        source: VersionedObjectArn::new(
            realm.realm_id,
            device.node_id(),
            folder.local_bucket.clone(),
            upload.relative.clone(),
            upload
                .local_version
                .ok_or("the upload names its local version")?,
        )?,
        blake3: upload.blake3,
        size: upload.size,
        target_bucket: REMOTE_BUCKET.to_string(),
        target_key: folder.remote.remote_key(&upload.relative),
        deleted: false,
        expected_head: None,
    };
    let token = AuthToken::internal(AuthContext {
        user_id: realm.user_id,
        realm_id: realm.realm_id,
        path_restrictions: None,
        session: None,
    });
    let peer = device.node_id();
    // A pull this node never accepted is unknown, never pending.
    assert_eq!(
        pull_status(&server.context, peer, token.clone(), &pull).await,
        SyncPullStatus::Unknown
    );
    let barrier = tokio::sync::Barrier::new(2);
    let pull_once = || async {
        barrier.wait().await;
        let accepted = accept_pull(&server.context, peer, token.clone(), pull.clone()).await;
        pull_done(&server.context, peer, &token, &pull, accepted).await
    };
    let (first, second) = tokio::join!(pull_once(), pull_once());
    let (first, second) = (first?, second?);
    assert_eq!(first.version_id, second.version_id);

    let versions = drive(
        ListVersionsOperation::new(ListVersionsInput {
            bucket: REMOTE_BUCKET.to_string(),
            prefix: Some(pull.target_key.clone()),
            delimiter: None,
            key_marker: None,
            version_id_marker: None,
            max_keys: None,
        }),
        &server.context,
    )
    .await?;
    assert_eq!(
        versions.items.len(),
        1,
        "one device version, one realm version"
    );
    Ok(())
}

/// Polls an accepted pull until the realm node answers for good, whatever the answer.
async fn pull_ended(
    context: &std::sync::Arc<DriverContext>,
    peer: aruna_core::id::NodeId,
    token: &AuthToken,
    pull: &SyncPull,
    status: SyncPullStatus,
) -> SyncPullStatus {
    let mut first = Some(status);
    let ended = poll_until(HANG_CAP, async || {
        let status = match first.take() {
            Some(status) => status,
            None => pull_status(context, peer, token.clone(), pull).await,
        };
        (!matches!(status, SyncPullStatus::Pending { .. })).then_some(status)
    })
    .await;
    ended.unwrap_or_else(|| panic!("hang cap fired: `a sync pull never ended`"))
}

/// A delete planned against one realm head never covers a version saved after it, and a
/// committed delete still replays once the head has moved to its own marker.
#[tokio::test]
async fn fences_stale_delete() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    create_bucket(&server.context, group_id, realm.user_id).await?;
    let root = tempfile::tempdir()?;
    let folder = bind(&realm, root.path(), group_id).await?;
    let key = folder.remote.remote_key("note.txt");
    let planned = put_object(&realm, &server.context, group_id, &key, b"synced").await?;
    // A colleague saves a new version after the device planned its delete.
    let saved = put_object(&realm, &server.context, group_id, &key, b"colleague").await?;
    let delete = |expected_head| -> TestResult<SyncPull> {
        Ok(SyncPull {
            source: VersionedObjectArn::new(
                realm.realm_id,
                device.node_id(),
                folder.local_bucket.clone(),
                "note.txt".to_string(),
                Ulid::from_parts(5, 5),
            )?,
            blake3: None,
            size: 0,
            target_bucket: REMOTE_BUCKET.to_string(),
            target_key: key.clone(),
            deleted: true,
            expected_head: Some(expected_head),
        })
    };
    let token = AuthToken::internal(AuthContext {
        user_id: realm.user_id,
        realm_id: realm.realm_id,
        path_restrictions: None,
        session: None,
    });
    let peer = device.node_id();
    let stale = delete(planned)?;
    // Delivered late or retried after the realm was unreachable, the stale delete is refused.
    for _ in 0..2 {
        let accepted = accept_pull(&server.context, peer, token.clone(), stale.clone()).await;
        assert_eq!(
            pull_ended(&server.context, peer, &token, &stale, accepted).await,
            SyncPullStatus::Refused(SyncRefusal::HeadChanged)
        );
    }
    let kept = read_object(&realm, &server.context, group_id, &key).await?;
    assert_eq!(kept, b"colleague");

    let current = delete(saved)?;
    let accepted = accept_pull(&server.context, peer, token.clone(), current.clone()).await;
    // The first request starts work. Even its first successful poll reads the stored receipt.
    assert!(matches!(accepted, SyncPullStatus::Pending { .. }));
    let marker = pull_done(&server.context, peer, &token, &current, accepted).await?;
    let replay = accept_pull(&server.context, peer, token, current).await;
    assert_eq!(
        replay,
        SyncPullStatus::Done(SyncPullAck {
            version_id: marker.version_id,
            already_applied: true,
        })
    );
    Ok(())
}

/// An upload that waited while a colleague saved the same key is refused, so the next pass keeps
/// the colleague's version beside the local file, also when the file was new on both sides.
#[tokio::test]
async fn keeps_colleague_version() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    // The device starts passes of its own every few seconds, which would meet the ones below.
    realm.hold_tasks(realm.user_node().node_id()).await;
    let group_id = realm.seed_group().await?;
    let device = manual_context(&realm.user_node().context);
    let server = realm.node(0);
    create_bucket(&server.context, group_id, realm.user_id).await?;
    let root = tempfile::tempdir()?;
    for key in ["note.txt", "gone.txt"] {
        std::fs::write(root.path().join(key), b"first")?;
    }
    let folder = bind(&realm, root.path(), group_id).await?;
    reconcile_folder(&device, &folder).await?;
    await_uploads(&realm).await?;
    delete_object(&realm, &server.context, group_id, "gone.txt").await?;

    // All uploads are planned, and a colleague saves two of the keys before the first one runs.
    let keys = ["note.txt", "new.txt"];
    for key in ["note.txt", "new.txt", "gone.txt"] {
        std::fs::write(root.path().join(key), b"from the laptop")?;
    }
    assert_eq!(reconcile_folder(&device, &folder).await?.uploads, 3);
    for key in keys {
        put_object(&realm, &server.context, group_id, key, b"from a colleague").await?;
    }
    await_uploads(&realm).await?;

    // While the copy of the colleague's version cannot be written, the local edit waits too.
    let spool = root.path().join(".aruna/tmp");
    std::fs::create_dir_all(root.path().join(".aruna"))?;
    std::fs::write(&spool, b"no directory")?;
    reconcile_folder(&device, &folder).await?;
    await_uploads(&realm).await?;
    let saved = read_object(&realm, &server.context, group_id, "note.txt").await?;
    assert_eq!(saved, b"from a colleague", "covered without a copy");
    std::fs::remove_file(&spool)?;
    reconcile_folder(&device, &folder).await?;

    let mut copies = 0;
    for entry in std::fs::read_dir(root.path())? {
        let path = entry?.path();
        if path.to_string_lossy().contains("conflicted copy") {
            assert_eq!(std::fs::read(&path)?, b"from a colleague");
            copies += 1;
        }
    }
    assert_eq!(
        copies, 2,
        "each version of the colleague lies on the device"
    );
    for key in keys {
        assert_eq!(std::fs::read(root.path().join(key))?, b"from the laptop");
    }
    await_uploads(&realm).await?;
    for key in ["note.txt", "gone.txt"] {
        let edited = read_object(&realm, &server.context, group_id, key).await?;
        assert_eq!(edited, b"from the laptop", "a local edit still wins");
    }
    let unknown = read_object(&realm, &server.context, group_id, "new.txt").await?;
    assert_eq!(unknown, b"from a colleague", "the owner decides a new file");
    Ok(())
}

/// A pulled version names the device it came from, and only that device keeps which local
/// file it was.
#[tokio::test]
async fn records_pull_origin() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    create_bucket(&server.context, group_id, realm.user_id).await?;
    let root = tempfile::tempdir()?;
    std::fs::write(root.path().join("note.txt"), b"from the device")?;
    let folder = bind(&realm, root.path(), group_id).await?;
    reconcile_folder(&device.context, &folder).await?;
    await_uploads(&realm).await?;

    let head = drive(
        HeadObjectOperation::new(HeadObjectInput {
            bucket: REMOTE_BUCKET.to_string(),
            key: "note.txt".to_string(),
            version_id: None,
        }),
        &server.context,
    )
    .await?;
    let device_id = device.node_id().to_string();
    assert_eq!(head.metadata.get(ORIGIN_DEVICE_TAG), Some(&device_id));
    let root_path = root.path().to_string_lossy().to_string();
    assert!(
        head.metadata
            .values()
            .all(|value| !value.contains(&root_path)),
        "no local path reaches the realm"
    );
    let version_id = head
        .resolved_version_id
        .or(head.version_id)
        .ok_or("the head names its version")?;
    let recorded = drive(
        ReadOriginOperation::new(realm.realm_id, REMOTE_BUCKET, "note.txt", Some(version_id)),
        &server.context,
    )
    .await?;
    assert_eq!(
        recorded.origin,
        Some(VersionOrigin::Upload {
            node_id: server.node_id(),
            device: Some(device_id.clone()),
            client: Some(UploadClient::Device),
        }),
        "the version's origin names the device"
    );
    let origin = drive(local_origin(version_id), &device.context)
        .await?
        .ok_or("the device keeps the origin of what it published")?;
    assert_eq!(origin.folder_id, folder.folder_id);
    assert_eq!(origin.relative, "note.txt");
    assert!(origin.modified_at_ms.is_some());
    Ok(())
}

#[tokio::test]
async fn creates_remote_bucket() -> TestResult<()> {
    // A create-enabled bind must create on the realm node before syncing either direction.
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    let root = tempfile::tempdir()?;
    std::fs::write(root.path().join("note.txt"), b"from the device")?;

    let folder = bind_folder(
        &manual_context(&device.context),
        BindFolderInput {
            folder_id: Ulid::generate(),
            root: root.path().to_string_lossy().to_string(),
            group_id,
            remote: RemoteBinding {
                node_id: server.node_id(),
                bucket: REMOTE_BUCKET.to_string(),
                prefix: String::new(),
            },
            create_bucket: true,
            mode: FolderMode::TwoWay,
            propagate_deletes: true,
            realm_id: realm.realm_id,
            user_id: realm.user_id,
        },
    )
    .await?;
    let bucket = drive(
        GetBucketOperation::new(REMOTE_BUCKET.to_string()),
        &server.context,
    )
    .await?;
    assert_eq!(bucket.group_id, group_id);

    let plan = reconcile_folder(&device.context, &folder).await?;
    assert_eq!(plan.uploads, 1);
    await_uploads(&realm).await?;
    assert_eq!(
        read_object(&realm, &server.context, group_id, "note.txt").await?,
        b"from the device"
    );

    put_object(
        &realm,
        &server.context,
        group_id,
        "shared.txt",
        b"from the realm",
    )
    .await?;
    reconcile_folder(&device.context, &folder).await?;
    assert_eq!(
        std::fs::read(root.path().join("shared.txt"))?,
        b"from the realm"
    );
    Ok(())
}

/// The bind answers before the directory is walked; the pass it wakes observes the folder and
/// publishes it in the background.
#[tokio::test]
async fn binds_before_scanning() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    let root = tempfile::tempdir()?;
    std::fs::write(root.path().join("note.txt"), b"from the device")?;

    let folder = bind_folder(&device.context, create_input(&realm, root.path(), group_id)).await?;
    assert_eq!(
        folder.observed_files, 0,
        "the bind must not walk the folder"
    );

    wait_until(
        "the background pass publishes the file",
        server.node_id(),
        || async {
            read_object(&realm, &server.context, group_id, "note.txt")
                .await
                .is_ok_and(|bytes| bytes == b"from the device")
        },
    )
    .await?;
    assert_eq!(
        drive(read_bound(folder.folder_id), &device.context)
            .await?
            .observed_files,
        1
    );
    Ok(())
}

/// A root that is not a usable directory is refused before the realm node creates the bucket.
#[tokio::test]
async fn refuses_missing_root() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    let root = tempfile::tempdir()?;

    let error = bind_folder(
        &device.context,
        create_input(&realm, &root.path().join("missing"), group_id),
    )
    .await
    .expect_err("a missing root is refused");
    assert!(matches!(
        error,
        FolderError::Offer(OfferedDirectoryError::Source(_))
    ));
    assert!(
        matches!(
            drive(
                GetBucketOperation::new(REMOTE_BUCKET.to_string()),
                &server.context
            )
            .await,
            Err(GetBucketError::NotFound)
        ),
        "a refused bind must not leave the bucket behind"
    );
    Ok(())
}

/// A bucket the owner asks for lands on the realm node without a folder; a name the node
/// already holds is refused whichever group holds it, and this computer holds no realm bucket.
#[tokio::test]
async fn creates_realm_bucket() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let other_group = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    let input = |group_id, node_id| RealmBucketInput {
        bucket: REMOTE_BUCKET.to_string(),
        group_id,
        node_id,
        realm_id: realm.realm_id,
        user_id: realm.user_id,
    };

    drive(
        create_realm_bucket(input(group_id, server.node_id())),
        &device.context,
    )
    .await?;
    let bucket = drive(
        GetBucketOperation::new(REMOTE_BUCKET.to_string()),
        &server.context,
    )
    .await?;
    assert_eq!(bucket.group_id, group_id);

    for group in [group_id, other_group] {
        assert_eq!(
            drive(
                create_realm_bucket(input(group, server.node_id())),
                &device.context
            )
            .await,
            Err(FolderError::BucketExists {
                node: server.node_id(),
                bucket: REMOTE_BUCKET.to_string(),
            })
        );
    }
    assert_eq!(
        drive(
            create_realm_bucket(input(group_id, device.node_id())),
            &device.context
        )
        .await,
        Err(FolderError::NotRealmNode(device.node_id()))
    );

    // A folder bind still adopts the bucket of its own group.
    let root = tempfile::tempdir()?;
    let folder = bind_folder(
        &manual_context(&device.context),
        create_input(&realm, root.path(), group_id),
    )
    .await?;
    assert_eq!(folder.state, FolderState::Active);

    // The node decides existence in its create transaction: one of two racing creates wins.
    let fresh = RealmBucketInput {
        bucket: "fresh-data".to_string(),
        ..input(group_id, server.node_id())
    };
    let (left, right) = tokio::join!(
        drive(create_realm_bucket(fresh.clone()), &device.context),
        drive(create_realm_bucket(fresh), &device.context)
    );
    let mut outcomes = [left, right];
    outcomes.sort_by_key(Result::is_err);
    assert_eq!(outcomes[0], Ok(()));
    assert_eq!(
        outcomes[1],
        Err(FolderError::BucketExists {
            node: server.node_id(),
            bucket: "fresh-data".to_string(),
        })
    );
    Ok(())
}

/// A pass that listed a folder before its unbind writes nothing for it afterwards: the offered
/// bucket and the sync rows do not come back.
#[tokio::test]
async fn skips_unbound_folder() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    create_bucket(&server.context, group_id, realm.user_id).await?;
    let root = tempfile::tempdir()?;
    std::fs::write(root.path().join("note.txt"), b"from the device")?;
    let listed = bind(&realm, root.path(), group_id).await?;

    drive(
        unbind_folder(listed.folder_id),
        &manual_context(&device.context),
    )
    .await?;
    reconcile_folders(&manual_context(&device.context)).await;
    let plan = reconcile_folder(&device.context, &listed).await?;
    assert_eq!(plan.uploads, 0);
    let offers = drive(ListOffersOperation::new(), &device.context).await?;
    assert!(
        offers
            .iter()
            .all(|offer| offer.bucket != listed.local_bucket)
    );
    let (entries, _) = drive(list_entries(listed.folder_id, None, None), &device.context).await?;
    assert!(entries.is_empty());
    Ok(())
}

/// An unbind cut short after it marked the folder, by a cancelled call or a restart, is finished
/// by the folder pass instead of staying `deleting`.
#[tokio::test]
async fn finishes_cancelled_unbind() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    create_bucket(&server.context, group_id, realm.user_id).await?;
    let root = tempfile::tempdir()?;
    std::fs::write(root.path().join("note.txt"), b"from the device")?;
    let folder = bind(&realm, root.path(), group_id).await?;
    reconcile_folder(&device.context, &folder).await?;
    assert!(
        drive(ListOffersOperation::new(), &device.context)
            .await?
            .iter()
            .any(|offer| offer.bucket == folder.local_bucket)
    );

    drive(
        set_folder_state(folder.folder_id, FolderState::Deleting),
        &device.context,
    )
    .await?;
    reconcile_folders(&manual_context(&device.context)).await;
    assert_eq!(
        drive(read_bound(folder.folder_id), &device.context).await,
        Err(FolderError::NotFound)
    );
    let offers = drive(ListOffersOperation::new(), &device.context).await?;
    assert!(
        offers
            .iter()
            .all(|offer| offer.bucket != folder.local_bucket)
    );
    let (entries, _) = drive(list_entries(folder.folder_id, None, None), &device.context).await?;
    assert!(entries.is_empty());
    assert!(
        matches!(
            drive(
                GetBucketOperation::new(folder.local_bucket.clone()),
                &device.context
            )
            .await,
            Err(GetBucketError::NotFound)
        ),
        "the unbind must not leave the folder's local bucket behind"
    );
    Ok(())
}

/// A bind that got no answer stays recorded as `binding`: it reserves the root against a retry,
/// and the folder pass, which also runs after a restart, creates the bucket and activates it.
#[tokio::test]
async fn recovers_interrupted_bind() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    let root = tempfile::tempdir()?;
    // Without the net handle no metadata request reaches the realm.
    let unanswered = std::sync::Arc::new(DriverContext {
        net_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        query_handle: None,
        graph_handle: None,
        task_handle: None,
        ..(*device.context).clone()
    });

    let input = create_input(&realm, root.path(), group_id);
    let folder_id = input.folder_id;
    assert_eq!(
        bind_folder(&unanswered, input).await,
        Err(FolderError::Unavailable)
    );
    // The device's own timer may already have finished it; either way the bind is recorded.
    let recorded = drive(read_bound(folder_id), &device.context).await?.state;
    assert!(
        matches!(
            recorded,
            FolderState::Binding {
                create_bucket: true
            } | FolderState::Active
        ),
        "{recorded:?}"
    );
    assert_eq!(
        bind_folder(
            &manual_context(&device.context),
            create_input(&realm, root.path(), group_id)
        )
        .await,
        Err(FolderError::RootOverlaps(
            root.path().to_string_lossy().to_string()
        ))
    );

    reconcile_folders(&manual_context(&device.context)).await;
    assert_eq!(
        drive(read_bound(folder_id), &device.context).await?.state,
        FolderState::Active
    );
    let bucket = drive(
        GetBucketOperation::new(REMOTE_BUCKET.to_string()),
        &server.context,
    )
    .await?;
    assert_eq!(bucket.group_id, group_id);
    Ok(())
}

#[tokio::test]
async fn refuses_foreign_bucket() -> TestResult<()> {
    // A create-enabled bind must not adopt a same-named bucket from another group.
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let foreign_group = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    create_bucket(&server.context, foreign_group, realm.user_id).await?;
    let root = tempfile::tempdir()?;

    let error = bind_folder(
        &device.context,
        BindFolderInput {
            folder_id: Ulid::generate(),
            root: root.path().to_string_lossy().to_string(),
            group_id,
            remote: RemoteBinding {
                node_id: server.node_id(),
                bucket: REMOTE_BUCKET.to_string(),
                prefix: String::new(),
            },
            create_bucket: true,
            mode: FolderMode::TwoWay,
            propagate_deletes: true,
            realm_id: realm.realm_id,
            user_id: realm.user_id,
        },
    )
    .await
    .expect_err("a bucket from another group must be refused");
    assert_eq!(
        error,
        FolderError::RemoteBucketConflict {
            bucket: REMOTE_BUCKET.to_string(),
            reason: format!("bucket \"{REMOTE_BUCKET}\" belongs to another group"),
        }
    );
    assert!(drive(list_folders(), &device.context).await?.is_empty());
    Ok(())
}

/// A file both sides changed keeps the local bytes, gains a conflicted copy and
/// publishes a new realm version; replacing it is an explicit, audited step
/// that applies exactly once.
#[tokio::test]
async fn resolves_conflicts() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let device = realm.user_node();
    let root = tempfile::tempdir()?;
    let file = root.path().join("paper.txt");
    let (_, action) = conflicting_edits(&realm, root.path()).await?;
    let applied = drive(
        apply_action(device.context.node_and_realm(), action.clone()),
        &device.context,
    )
    .await?;
    assert_eq!(applied.outcome, ActionOutcome::Applied);
    assert_eq!(std::fs::read(&file)?, b"the realm's edit");

    // The same request twice must not replace the new bytes again.
    let replayed = drive(
        apply_action(device.context.node_and_realm(), action),
        &device.context,
    )
    .await?;
    assert_eq!(replayed.outcome, ActionOutcome::Stale);
    assert_eq!(std::fs::read(&file)?, b"the realm's edit");
    Ok(())
}

/// Both sides change `paper.txt` before one pass, and the realm gets the owner's edit. Answers the
/// folder and the replace action for the entry as the owner saw it. Only the passes of the test
/// run: one of the device's own timer would settle the conflict before the owner answers.
async fn conflicting_edits(
    realm: &Topology,
    root: &std::path::Path,
) -> TestResult<(SyncedFolder, ApplyActionInput)> {
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    create_bucket(&server.context, group_id, realm.user_id).await?;

    let file = root.join("paper.txt");
    std::fs::write(&file, b"first")?;
    realm.hold_tasks(device.node_id()).await;
    let folder = bind(realm, root, group_id).await?;
    reconcile_folder(&device.context, &folder).await?;
    await_uploads(realm).await?;

    // Both sides move before the next pass.
    std::fs::write(&file, b"the owner's own edit")?;
    put_object(
        realm,
        &server.context,
        group_id,
        "paper.txt",
        b"the realm's edit",
    )
    .await?;
    reconcile_folder(&device.context, &folder).await?;

    assert_eq!(std::fs::read(&file)?, b"the owner's own edit");
    let base = entry_of(&device.context, folder.folder_id, "paper.txt").await?;
    let EntryState::Conflict {
        conflicted_copy, ..
    } = base.entry.clone()
    else {
        return Err(format!("both sides changed: {:?}", base.entry).into());
    };
    assert_eq!(
        std::fs::read(root.join(&conflicted_copy))?,
        b"the realm's edit"
    );
    await_uploads(realm).await?;
    assert_eq!(
        read_object(realm, &server.context, group_id, "paper.txt").await?,
        b"the owner's own edit",
        "a local edit always becomes the next realm version"
    );

    // The portal sends back what it is shown, here after the owner's own edit is confirmed.
    let base = entry_of(&device.context, folder.folder_id, "paper.txt").await?;
    let local = base.local.clone().ok_or("the entry names its local side")?;
    let shown = entry_view("paper.txt".to_string(), base);
    assert_eq!(shown.state, EntryStateName::Conflict);
    let version = shown.remote.and_then(|side| side.version_id);
    let expected = ExpectedEntry {
        fingerprint: local.fingerprint.ok_or("a local fingerprint")?,
        blake3: local.blake3.ok_or("a local hash")?,
        remote_version: version.map(|version| version.parse()).transpose()?,
    };
    let action = ApplyActionInput {
        folder_id: folder.folder_id,
        kind: ActionKind::Replace,
        scope: ActionScope::Entry {
            relative: "paper.txt".to_string(),
        },
        expected: Some(expected),
        actor: realm.user_id,
    };
    Ok((folder, action))
}

/// An owner may answer a conflict after a pass settled it. The answer names the version the
/// owner chose or nothing is replaced, and later passes publish the choice instead of undoing it.
#[tokio::test]
async fn keeps_chosen_version() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let device = realm.user_node();
    let root = tempfile::tempdir()?;
    let file = root.path().join("paper.txt");
    let (folder, mut action) = conflicting_edits(&realm, root.path()).await?;
    let shown = entry_of(&device.context, folder.folder_id, "paper.txt").await?;
    let EntryState::Conflict { remote_version, .. } = shown.entry else {
        return Err(format!("the conflict is reported: {:?}", shown.entry).into());
    };
    reconcile_folder(&device.context, &folder).await?;
    let settled = entry_of(&device.context, folder.folder_id, "paper.txt").await?;
    assert_eq!(settled.entry, EntryState::InSync);

    let apply = async |action: ApplyActionInput| {
        let apply = apply_action(device.context.node_and_realm(), action);
        drive(apply, &device.context).await
    };
    assert_eq!(apply(action.clone()).await?.outcome, ActionOutcome::Stale);
    assert_eq!(std::fs::read(&file)?, b"the owner's own edit");

    let expected = action.expected.as_mut().ok_or("the shown bytes")?;
    expected.remote_version = Some(remote_version);
    assert_eq!(apply(action).await?.outcome, ActionOutcome::Applied);
    for _ in 0..2 {
        assert_eq!(std::fs::read(&file)?, b"the realm's edit");
        reconcile_folder(&device.context, &folder).await?;
        await_uploads(&realm).await?;
    }
    assert_eq!(std::fs::read(&file)?, b"the realm's edit");
    let server = &realm.node(0).context;
    assert_eq!(
        read_object(&realm, server, folder.group_id, "paper.txt").await?,
        b"the realm's edit"
    );
    Ok(())
}

#[tokio::test]
async fn refuses_invalid_remotes() -> TestResult<()> {
    // Binding validates both realm membership and remote bucket existence.
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    let root = tempfile::tempdir()?;
    let input = |node_id| BindFolderInput {
        folder_id: Ulid::generate(),
        root: root.path().to_string_lossy().to_string(),
        group_id,
        remote: RemoteBinding {
            node_id,
            bucket: REMOTE_BUCKET.to_string(),
            prefix: String::new(),
        },
        create_bucket: false,
        mode: FolderMode::TwoWay,
        propagate_deletes: true,
        realm_id: realm.realm_id,
        user_id: realm.user_id,
    };

    let missing = bind_folder(&device.context, input(server.node_id()))
        .await
        .expect_err("the missing remote bucket is refused");
    assert_eq!(
        missing,
        FolderError::RemoteBucketMissing {
            node: server.node_id(),
            bucket: REMOTE_BUCKET.to_string(),
        }
    );
    assert_eq!(
        missing.to_string(),
        format!(
            "the bucket \"{REMOTE_BUCKET}\" does not exist on node {}",
            server.node_id()
        )
    );

    assert_eq!(
        bind_folder(&device.context, input(device.node_id()))
            .await
            .expect_err("a user node is not a realm server"),
        FolderError::NotRealmNode(device.node_id())
    );
    assert!(drive(list_folders(), &device.context).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn recovers_missing_bucket() -> TestResult<()> {
    // A missing bucket records the pass, then a recreated bucket revives its upload.
    let realm = Topology::spawn(MANAGEMENT_NODES, USER_NODES, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = realm.user_node();
    let server = realm.node(0);
    create_bucket(&server.context, group_id, realm.user_id).await?;
    let root = tempfile::tempdir()?;
    std::fs::write(root.path().join("note.txt"), b"from the device")?;
    let folder = bind(&realm, root.path(), group_id).await?;

    drive(
        DeleteBucketOperation::new(REMOTE_BUCKET.to_string()),
        &server.context,
    )
    .await?;
    let error = reconcile_folder(&device.context, &folder)
        .await
        .expect_err("the missing bucket is reported");
    assert_eq!(error, ReconcileFolderError::Refused(SyncRefusal::NotFound));
    let failed = drive(read_bound(folder.folder_id), &device.context).await?;
    assert_eq!(
        failed.last_error.as_deref(),
        Some(error.describe(&folder.remote).as_str())
    );
    assert!(
        failed
            .last_error
            .as_deref()
            .is_some_and(|m| m.contains(REMOTE_BUCKET))
    );
    assert!(failed.last_error_ms.is_some());
    assert_eq!(failed.observed_files, 1);
    assert_eq!(failed.last_reconcile_ms, folder.last_reconcile_ms);

    let sweep = drive(
        offer_directory(OfferDirectoryInput {
            bucket: folder.local_bucket.clone(),
            root: folder.root.clone(),
            group_id,
            realm_id: realm.realm_id,
            node_id: device.node_id(),
            user_id: realm.user_id,
        }),
        &device.context,
    )
    .await?;
    let local = sweep.observed.first().ok_or("the local file is observed")?;
    let upload = SyncUpload {
        folder_id: folder.folder_id,
        relative: local.relative.clone(),
        deleted: false,
        fingerprint: local.fingerprint.clone(),
        blake3: None,
        size: local.size,
        local_version: Some(local.version_id),
        remote_version: None,
        queued_at_ms: 1,
        state: UploadState::Failed {
            reason: "NotFound".to_string(),
            retryable: false,
        },
    };
    let (key_space, key, value) = upload_entry(&upload)?;
    let stored = device
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space,
            key,
            value,
            txn_id: None,
        })
        .await;
    assert!(matches!(
        stored,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));

    create_bucket(&server.context, group_id, realm.user_id).await?;
    let plan = reconcile_folder(&device.context, &failed).await?;
    assert_eq!(plan.uploads, 1);
    let recovered = drive(read_bound(folder.folder_id), &device.context).await?;
    assert_eq!(recovered.last_error, None);
    assert_eq!(recovered.last_error_ms, None);
    assert_eq!(recovered.observed_files, 1);
    await_uploads(&realm).await?;
    assert_eq!(
        read_object(&realm, &server.context, group_id, "note.txt").await?,
        b"from the device"
    );
    Ok(())
}
