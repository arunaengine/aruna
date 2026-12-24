//! Tests that a device holding no realm data fetches realm documents by routed read.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::topology;

use std::collections::{HashMap, HashSet};

use aruna_clock::unix_timestamp_secs;
use aruna_core::document::DocumentTarget;
use aruna_core::keyspaces::USER_KEYSPACE;
use aruna_core::node::state::ReadInfoOperation;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::RealmNodeKind;
use aruna_core::structs::identity::user::User;
use aruna_core::structs::storage::node_info::NodeUrls;
use aruna_core::user::id::UserId;
use aruna_ops_identity::auth::revoke_token::{
    RevokeTokenAdmission, RevokeTokenConfig, RevokeTokenOperation,
};
use aruna_ops_identity::device_node::realm_documents::{fetch_realm_documents, realm_removed};
use aruna_ops_identity::groups::list_groups::ListGroupOperation;
use aruna_ops_identity::sync::replicate_documents::{
    ReplicateDocumentsConfig, ReplicateDocumentsOperation,
};
use aruna_ops_identity::users::read_document::ReadUserOperation;
use aruna_ops_work::node::info::flows::SeedInfoOperation;
use aruna_runner::driver::drive;
use aruna_runner::driver::node_facts;
use ulid::Ulid;

use crate::convergence::wait_for_convergence;
use aruna_ops_identity::auth::bearer_token::TokenRevokedOperation;
use topology::{
    TestNode, TestResult, Topology, read_group_auth, read_group_record, read_realm_auth,
    read_realm_config, replicate_config, spawn_node, write,
};

const MANAGEMENT_NODES: usize = 2;
const REPLICATION_FACTOR: u32 = 1;
/// Far above an in-process exchange, and never a performance assertion: it is
/// only here so a hung peer ends the test instead of the suite.
const FETCH_BUDGET: std::time::Duration = std::time::Duration::from_secs(30);

#[tokio::test]
async fn device_fetches_revocation() -> TestResult<()> {
    // The realm revokes a token while the device is away.
    let realm = Topology::spawn(MANAGEMENT_NODES, 0, REPLICATION_FACTOR).await?;
    let realm_id = realm.realm_id;
    let token_hash = "a".repeat(64);

    drive(
        RevokeTokenOperation::new(RevokeTokenConfig {
            actor: realm.actor(realm.node(0)),
            token_hash: token_hash.clone(),
            expires_at: unix_timestamp_secs() + 3_600,
            token_owner: realm.user_id,
            admission: RevokeTokenAdmission::Privileged,
            now: unix_timestamp_secs(),
        }),
        realm.node(0).context.as_ref(),
    )
    .await?;
    // The device takes the first realm node's answer, in a shuffled order, so every realm node
    // must hold the revocation before it asks; one replication pass may leave one behind.
    wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
        "the revocation did not reach every realm node",
        || async {
            replicate_config(&realm.nodes, realm_id).await;
            let mut missing = 0;
            for node in &realm.nodes {
                let config = read_realm_config(node, realm_id).await?;
                missing += usize::from(!config.token_revoked(&token_hash, unix_timestamp_secs()));
            }
            Ok(missing)
        },
    )
    .await?;

    // The device joins afterwards, with the configuration as it was before the
    // revocation: exactly what a device that was closed comes back to.
    let device = join_device(&realm).await?;
    assert!(
        !drive(
            TokenRevokedOperation::new(realm_id, &token_hash),
            &device.context
        )
        .await?,
        "the device must not know the revocation before it fetches anything"
    );

    assert!(
        drive(
            fetch_realm_documents(device.context.node_and_realm(), FETCH_BUDGET),
            &device.context
        )
        .await
        .unwrap_or(false),
        "a realm node must serve the device the realm documents"
    );
    assert!(
        drive(
            TokenRevokedOperation::new(realm_id, &token_hash),
            &device.context
        )
        .await?,
        "the device must deny a token the realm revoked while it was away"
    );
    Ok(())
}

#[tokio::test]
async fn device_fetches_owner() -> TestResult<()> {
    // The owner's profile lives on the realm nodes; a device holds no copy
    // until it fetches, and the owner's own token would find nothing there.
    let realm = Topology::spawn(MANAGEMENT_NODES, 0, REPLICATION_FACTOR).await?;
    let owner = User {
        user_id: realm.user_id,
        name: "Device Owner".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: HashSet::new(),
        attributes: HashMap::from([("ui.theme".to_string(), "dark".to_string())]),
    };
    for node in &realm.nodes {
        write(
            node,
            USER_KEYSPACE,
            realm.user_id.to_bytes(),
            owner.to_bytes(&realm.actor(node))?,
        )
        .await?;
    }
    let device = join_device(&realm).await?;
    assert!(
        drive(
            ReadUserOperation::new(realm.user_id),
            device.context.as_ref()
        )
        .await
        .is_err(),
        "the device must not hold the owner before it fetches anything"
    );

    assert!(
        drive(
            fetch_realm_documents(device.context.node_and_realm(), FETCH_BUDGET),
            &device.context
        )
        .await
        .unwrap_or(false),
        "a realm node must serve the device the realm documents"
    );
    let fetched = drive(
        ReadUserOperation::new(realm.user_id),
        device.context.as_ref(),
    )
    .await?;
    assert_eq!(fetched, owner);
    Ok(())
}

#[tokio::test]
async fn device_follows_merge() -> TestResult<()> {
    // An account merge gave the device to another account while its own copy names the old one.
    let realm = Topology::spawn(MANAGEMENT_NODES, 0, REPLICATION_FACTOR).await?;
    let device = join_device(&realm).await?;
    let owner = User {
        user_id: UserId::local(Ulid::generate(), realm.realm_id),
        name: "Remaining Account".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: HashSet::new(),
        attributes: HashMap::new(),
    };
    for node in &realm.nodes {
        write(
            node,
            USER_KEYSPACE,
            owner.user_id.to_bytes(),
            owner.to_bytes(&realm.actor(node))?,
        )
        .await?;
    }
    set_listed(&realm, &device, Some(owner.user_id)).await?;

    assert!(
        drive(
            fetch_realm_documents(device.context.node_and_realm(), FETCH_BUDGET),
            &device.context
        )
        .await
        .unwrap_or(false),
        "a realm node must serve the device its new owner's documents"
    );
    let config = read_realm_config(&device, realm.realm_id).await?;
    let kind = config.node_kind(&device.node_id()).cloned();
    assert_eq!(
        kind,
        Some(RealmNodeKind::User {
            owner: owner.user_id
        })
    );
    let read = |user_id| drive(ReadUserOperation::new(user_id), device.context.as_ref());
    assert_eq!(read(owner.user_id).await?, owner);
    assert!(
        read(realm.user_id).await.is_err(),
        "the new owner's profile must not be stored as the old owner's"
    );
    Ok(())
}

#[tokio::test]
async fn device_fetches_groups() -> TestResult<()> {
    // Group documents replicate on a plane devices are excluded from, so the fetch is the only
    // way the owner's groups reach a device.
    let realm = Topology::spawn(MANAGEMENT_NODES, 0, REPLICATION_FACTOR).await?;
    let group_id = realm.seed_group().await?;
    let device = join_device(&realm).await?;
    assert!(read_group_record(&device, group_id).await?.is_none());
    assert!(read_group_auth(&device, group_id).await?.is_none());

    assert!(
        drive(
            fetch_realm_documents(device.context.node_and_realm(), FETCH_BUDGET),
            &device.context
        )
        .await
        .unwrap_or(false),
        "a realm node must serve the device the realm documents"
    );

    let stored = read_group_record(&device, group_id)
        .await?
        .ok_or("the device must hold the group record")?;
    assert_eq!(Group::from_bytes(&stored)?.group_id, group_id);
    let stored_auth = read_group_auth(&device, group_id)
        .await?
        .ok_or("the device must hold the group authorization")?;
    let roles = GroupAuthorizationDocument::from_bytes(&stored_auth)?.roles;
    assert!(
        roles
            .values()
            .any(|role| role.name == "admin" && role.assigned_users.contains(&realm.user_id))
    );

    // The uniform read path finds it, so no device branch is left anywhere.
    let listed = drive(ListGroupOperation::new(), device.context.as_ref()).await?;
    assert_eq!(
        listed
            .iter()
            .map(|group| group.group_id)
            .collect::<Vec<_>>(),
        vec![group_id]
    );

    // An unversioned snapshot cannot prove a group the answer omits was removed
    // rather than still replicating, so a group the realm does not list stays.
    let realm_auth = read_realm_auth(&device, realm.realm_id).await?;
    assert!(realm_auth.is_some());
    let stale = cache_stale_group(&realm, &device).await?;

    assert!(
        drive(
            fetch_realm_documents(device.context.node_and_realm(), FETCH_BUDGET),
            &device.context
        )
        .await
        .unwrap_or(false),
        "a realm node must serve the device the realm documents"
    );

    assert!(read_group_record(&device, stale).await?.is_some());
    assert!(read_group_auth(&device, stale).await?.is_some());
    assert!(read_group_record(&device, group_id).await?.is_some());
    assert_eq!(
        read_realm_auth(&device, realm.realm_id).await?,
        realm_auth,
        "the realm authorization row is not a group row"
    );
    Ok(())
}

#[tokio::test]
async fn device_fetches_nodes() -> TestResult<()> {
    // One device document beat must install every realm node's advertised urls.
    let realm = Topology::spawn(MANAGEMENT_NODES, 0, REPLICATION_FACTOR).await?;
    let node_ids = realm.config.sync_eligible_nodes()?;
    let mut expected = HashMap::new();
    for (index, node) in realm.nodes.iter().enumerate() {
        let urls = NodeUrls {
            api: Some(format!("https://api-{index}.example.test")),
            s3: Some(format!("https://s3-{index}.example.test")),
        };
        expected.insert(node.node_id(), urls.clone());
        let facts = node_facts(node.context.as_ref());
        let seed = SeedInfoOperation::new(realm.realm_id, node.node_id(), urls, facts, false);
        drive(seed, node.context.as_ref())
            .await
            .map_err(std::io::Error::other)?;
        drive(
            ReplicateDocumentsOperation::new(ReplicateDocumentsConfig {
                realm_id: realm.realm_id,
                local_node_id: node.node_id(),
                excluded_peers: Vec::new(),
                documents: vec![DocumentTarget::NodeInfo {
                    realm_id: realm.realm_id,
                    node_id: node.node_id(),
                }],
                allow_genesis: true,
            }),
            node.context.as_ref(),
        )
        .await?;
    }
    wait_for_convergence::<_, _, Box<dyn std::error::Error>>(
        "node info documents did not converge before the device beat",
        || async {
            let mut missing = 0;
            for node in &realm.nodes {
                let read = ReadInfoOperation::new(node_ids.clone());
                let documents = drive(read, node.context.as_ref())
                    .await
                    .map_err(std::io::Error::other)?;
                missing += node_ids.len().saturating_sub(documents.len());
            }
            Ok(missing)
        },
    )
    .await?;

    let device = join_device(&realm).await?;
    assert!(
        drive(
            fetch_realm_documents(device.context.node_and_realm(), FETCH_BUDGET),
            &device.context
        )
        .await
        .unwrap_or(false),
        "the device beat must fetch the realm documents"
    );
    let documents = drive(
        ReadInfoOperation::new(node_ids.clone()),
        device.context.as_ref(),
    )
    .await
    .map_err(std::io::Error::other)?;
    assert_eq!(documents.len(), node_ids.len());
    for (node_id, urls) in expected {
        assert_eq!(
            documents
                .get(&node_id)
                .map(|document| document.urls.clone()),
            Some(urls)
        );
    }
    Ok(())
}

/// Caches a group the realm does not have, as an earlier fetch would have left
/// one the owner has since been removed from. Returns its id.
async fn cache_stale_group(realm: &Topology, device: &TestNode) -> TestResult<Ulid> {
    let group_id = Ulid::generate();
    let group = Group {
        display_name: "stale".to_string(),
        group_id,
        realm_id: realm.realm_id,
        roles: HashSet::new(),
        owner: realm.user_id,
    };
    let authorization =
        GroupAuthorizationDocument::default_group_doc(realm.user_id, realm.realm_id, group_id);
    let actor = realm.actor(device);
    write(
        device,
        aruna_core::keyspaces::GROUP_KEYSPACE,
        group_id.to_bytes().to_vec(),
        group.to_bytes(&actor)?,
    )
    .await?;
    write(
        device,
        aruna_core::keyspaces::AUTH_KEYSPACE,
        group_id.to_bytes().to_vec(),
        authorization.to_bytes(&actor)?,
    )
    .await?;
    Ok(group_id)
}

/// A device the realm removed learns it from the membership refusals, keeps its cache, and
/// forgets the state again once the realm admits it back.
#[tokio::test]
async fn device_learns_removal() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, 0, REPLICATION_FACTOR).await?;
    let realm_id = realm.realm_id;
    let device = join_device(&realm).await?;
    assert!(
        drive(
            fetch_realm_documents(device.context.node_and_realm(), FETCH_BUDGET),
            &device.context
        )
        .await
        .unwrap_or(false)
    );

    set_listed(&realm, &device, None).await?;
    assert!(
        !drive(
            fetch_realm_documents(device.context.node_and_realm(), FETCH_BUDGET),
            &device.context
        )
        .await
        .unwrap_or(false)
    );
    assert!(
        !drive(realm_removed(realm_id), &device.context)
            .await
            .unwrap_or(false),
        "one refusal round may be a restarting realm"
    );
    assert!(
        !drive(
            fetch_realm_documents(device.context.node_and_realm(), FETCH_BUDGET),
            &device.context
        )
        .await
        .unwrap_or(false)
    );
    assert!(
        drive(realm_removed(realm_id), &device.context)
            .await
            .unwrap_or(false)
    );
    assert!(
        read_realm_config(&device, realm_id).await.is_ok(),
        "nothing on the device is wiped"
    );

    set_listed(&realm, &device, Some(realm.user_id)).await?;
    assert!(
        drive(
            fetch_realm_documents(device.context.node_and_realm(), FETCH_BUDGET),
            &device.context
        )
        .await
        .unwrap_or(false)
    );
    assert!(
        !drive(realm_removed(realm_id), &device.context)
            .await
            .unwrap_or(false)
    );
    Ok(())
}

/// A device removed while it was away is refused at admission on its first contact, and
/// learns its removal from that alone.
#[tokio::test]
async fn offline_learns_removal() -> TestResult<()> {
    let realm = Topology::spawn(MANAGEMENT_NODES, 0, REPLICATION_FACTOR).await?;
    let device = join_device(&realm).await?;
    set_listed(&realm, &device, None).await?;
    for _ in 0..2 {
        assert!(
            !drive(
                fetch_realm_documents(device.context.node_and_realm(), FETCH_BUDGET),
                &device.context
            )
            .await
            .unwrap_or(false)
        );
    }
    assert!(
        drive(realm_removed(realm.realm_id), &device.context)
            .await
            .unwrap_or(false)
    );
    Ok(())
}

/// Lists the device as `owner`'s in every realm node's configuration, or removes it from all.
async fn set_listed(realm: &Topology, device: &TestNode, owner: Option<UserId>) -> TestResult<()> {
    for node in &realm.nodes {
        let mut known = read_realm_config(node, realm.realm_id).await?;
        match owner {
            Some(owner) => known.ensure_node(device.node_id(), RealmNodeKind::User { owner }),
            None => known
                .nodes
                .retain(|entry| entry.node_id != device.node_id().to_string()),
        }
        write(
            node,
            aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
            realm.realm_id.as_bytes().to_vec(),
            known.to_bytes(&realm.actor(node))?,
        )
        .await?;
        node.net.refresh_document_peers(&known).await?;
    }
    Ok(())
}

/// Spawns a device of the realm's user, meshes it with every realm node and
/// registers it in their configurations. The device itself starts from the
/// fixture's configuration: what a device that was closed comes back with.
async fn join_device(realm: &Topology) -> TestResult<TestNode> {
    let realm_id = realm.realm_id;
    let kind = RealmNodeKind::User {
        owner: realm.user_id,
    };
    let device = spawn_node(realm_id, kind.clone()).await?;
    for node in &realm.nodes {
        device.net.add_peer_addr(node.net.endpoint_addr()).await;
        node.net.add_peer_addr(device.net.endpoint_addr()).await;
        let mut known = read_realm_config(node, realm_id).await?;
        known.ensure_node(device.node_id(), kind.clone());
        write(
            node,
            aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            known.to_bytes(&realm.actor(node))?,
        )
        .await?;
        node.net.refresh_document_peers(&known).await?;
    }
    let mut config = realm.config.clone();
    config.ensure_node(device.node_id(), kind);
    let actor = Actor {
        node_id: device.node_id(),
        user_id: realm.user_id,
        realm_id,
    };
    write(
        &device,
        aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
        realm_id.as_bytes().to_vec(),
        config.to_bytes(&actor)?,
    )
    .await?;
    device.net.refresh_document_peers(&config).await?;
    Ok(device)
}
