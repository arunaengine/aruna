//! Runs applet operations against in-memory storage: drafts and their room, the notice feed an
//! edge follows, and visit caps under concurrent counting.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use aruna_core::applet::notices::notice_prefix;
use aruna_core::applet::record::{Applet, Draft, Lifecycle, VersionState};
use aruna_core::applet::usage::Caps;
use aruna_core::effects::StorageEffect;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{AUTH_KEYSPACE, REALM_CONFIG_KEYSPACE, USER_KEYSPACE};
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission, Role};
use aruna_core::structs::identity::features::{Feature, FeatureMode};
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::identity::user::User;
use aruna_core::user::id::UserId;
use aruna_ops_identity::users::account_status::{AccountStatusConfig, AccountStatusOperation};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{read_value, seed_access, write_entries, write_value};
use ulid::Ulid;

use super::change::tests::{applet, version};
use super::change::{AppletChange, ChangeAppletOperation};
use super::create::{CreateAppletOperation, Hosting, NewApplet};
use super::feed::FeedOperation;
use super::identity::SyncIdentityOperation;
use super::visits::CountVisitOperation;
use super::{AppletAccessOperation, AppletError, Need, record_rows};

// A purge that runs or counters that are rebuilt pass by themselves, so the visitor may try again.
#[test]
fn busy_storage_passes() {
    let error = super::release::git_error(aruna_ops_data::git::GitError::Unavailable);
    assert!(matches!(error, AppletError::Unavailable(_)), "{error:?}");
}

#[tokio::test]
async fn drafts_notices_caps() {
    let node = iroh::SecretKey::from_bytes(&[1; 32]).public();
    let context =
        aruna_runner::testing::test_context(aruna_storage::storage::memory::MemoryStorage::open());
    let (realm, group) = (RealmId([5; 32]), Ulid::from_bytes([10; 16]));
    let owner = aruna_runner::testing::seed_access(&context, (realm, group, node), "/none").await;
    let hosting = Hosting {
        node,
        applet_domain: "apps.example.org".into(),
        visitor_salt: [1; 32],
    };
    let request = NewApplet {
        group_id: group,
        name: "Bakta".into(),
        slug: "bakta".into(),
        repository: None,
    };
    let refused = drive(
        CreateAppletOperation::new(&owner, request.clone(), hosting.clone()),
        &context,
    )
    .await;
    assert!(
        matches!(refused, Err(AppletError::FeatureOff(Feature::Applets, _))),
        "{refused:?}"
    );
    let mut config = RealmConfigDocument::new(realm, Vec::new(), 1);
    config.features.insert(
        Feature::Applets,
        FeatureMode::Scoped {
            default: true,
            groups: Default::default(),
        },
    );
    let actor = Actor {
        node_id: node,
        user_id: owner.user_id,
        realm_id: realm,
    };
    let _ = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: REALM_CONFIG_KEYSPACE,
            key: realm.as_bytes().to_vec().into(),
            value: config.to_bytes(&actor).unwrap().into(),
            txn_id: None,
        })
        .await;
    let created = CreateAppletOperation::new(&owner, request, hosting);
    let applet = drive(created, &context).await.unwrap();
    let change =
        |change| ChangeAppletOperation::new(&owner, (applet.applet_id, None), change, node);

    // One room: the second build is refused until the first draft is gone.
    let start = |seed: u8| AppletChange::StartBuild {
        draft: Box::new(Draft {
            build_id: Ulid::from_bytes([seed; 16]),
            job_id: Ulid::from_bytes([seed; 16]),
            commit: "abc".into(),
            started_by: owner.user_id,
            started_at_ms: 0,
            expires_at_ms: 0,
            manifest: None,
            failed: None,
        }),
        max: 1,
        ttl_ms: 60_000,
    };
    let first = drive(change(start(1)), &context).await.unwrap();
    assert!(first.drafts[0].expires_at_ms > first.drafts[0].started_at_ms);
    let full = drive(change(start(2)), &context).await;
    assert!(matches!(full, Err(AppletError::Conflict(_))), "{full:?}");
    let drop = AppletChange::DropDraft {
        build_id: Ulid::from_bytes([1; 16]),
    };
    drive(change(drop), &context).await.unwrap();
    drive(change(start(2)), &context).await.unwrap();

    // Drafts tell the edge nothing; an embedding change names the applet's hosts.
    let feed = || FeedOperation::new(notice_prefix(), 10, Duration::ZERO);
    assert!(drive(feed(), &context).await.unwrap().notices.is_empty());
    let embed = AppletChange::Embedding {
        enabled: true,
        origins: Vec::new(),
    };
    drive(change(embed), &context).await.unwrap();
    let page = drive(feed(), &context).await.unwrap();
    assert_eq!(page.notices.len(), 1);
    assert_eq!(
        page.notices[0].hosts,
        vec!["bakta.apps.example.org".to_string()]
    );
    let after = page.last.unwrap();
    let rest = FeedOperation::new(after, 10, Duration::ZERO);
    assert!(drive(rest, &context).await.unwrap().notices.is_empty());

    // A visitor gets one action this hour; another visitor still has its own.
    let caps = Caps {
        hourly: Some(1),
        daily: None,
        applet_daily: Some(2),
    };
    let count = |visitor: &str| CountVisitOperation::new(applet.applet_id, visitor, caps);
    drive(count("ab"), &context).await.unwrap();
    let limited = drive(count("ab"), &context).await;
    assert!(
        matches!(limited, Err(AppletError::Limited(..))),
        "{limited:?}"
    );
    drive(count("cd"), &context).await.unwrap();
    let applet_cap = drive(count("ef"), &context).await;
    assert!(
        matches!(applet_cap, Err(AppletError::Limited(..))),
        "{applet_cap:?}"
    );
}

#[tokio::test]
async fn pause_without_approver() {
    // A pause takes the applet's rights away also after its approver lost the admin role, and so
    // does an upkeep when no approved version is left that names one.
    for pruned in [false, true] {
        rights_end(pruned).await;
    }
}

/// A live applet that reads a folder with its own account, and the administrator who approved it.
async fn live_applet() -> (DriverContext, Applet, AuthContext) {
    let context =
        aruna_runner::testing::test_context(aruna_storage::storage::memory::MemoryStorage::open());
    let mut applet = applet();
    let (realm, group, node) = (RealmId([2; 32]), applet.group_id, applet.host_node);
    let approver = seed_access(&context, (realm, group, node), "/none").await;
    let mut entry = version(1);
    entry.state = VersionState::Approved;
    entry.approved_by = Some(approver.user_id);
    applet.versions.push(entry);
    applet.live = Some(1);
    applet.lifecycle = Lifecycle::Live;
    applet.grants.read = vec![format!("/{realm}/g/{group}/data/{node}/results/**")];
    write_entries(&context.storage_handle, record_rows(&applet).unwrap()).await;
    let sync = SyncIdentityOperation::new(&applet, (node, realm));
    let synced = drive(sync, &context).await.unwrap();
    (context, synced, approver)
}

/// Makes `admin` the only administrator of the applet's group; `writer` may write its data.
async fn replace_admin(context: &DriverContext, applet: &Applet, admin: UserId, writer: UserId) {
    let storage = &context.storage_handle;
    let key = applet.group_id.to_bytes().to_vec();
    let row = read_value(storage, AUTH_KEYSPACE, key.clone()).await;
    let mut auth = GroupAuthorizationDocument::from_bytes(&row.unwrap()).unwrap();
    for role in auth.roles.values_mut().filter(|role| role.name == "admin") {
        role.assigned_users = HashSet::from([admin]);
    }
    let role_id = Ulid::from_bytes([44; 16]);
    let data = format!("/{}/g/{}/data/**", admin.realm_id, applet.group_id);
    let role = Role {
        role_id,
        name: "writer".into(),
        permissions: HashMap::from([(data, Permission::WRITE)]),
        assigned_users: HashSet::from([writer]),
    };
    auth.roles.insert(role_id, role);
    let actor = Actor {
        node_id: applet.host_node,
        user_id: admin,
        realm_id: admin.realm_id,
    };
    let row = auth.to_bytes(&actor).unwrap();
    write_value(storage, AUTH_KEYSPACE, key, row).await;
}

/// Switches applets on for the realm and answers `person` as an actor on `node`.
async fn enable_applets(context: &DriverContext, person: &AuthContext, node_id: NodeId) -> Actor {
    let mut config = RealmConfigDocument::new(person.realm_id, Vec::new(), 1);
    let on = FeatureMode::Scoped {
        default: true,
        groups: Default::default(),
    };
    config.features.insert(Feature::Applets, on);
    let actor = Actor {
        node_id,
        user_id: person.user_id,
        realm_id: person.realm_id,
    };
    let row = config.to_bytes(&actor).unwrap();
    let key = person.realm_id.as_bytes().to_vec();
    write_value(&context.storage_handle, REALM_CONFIG_KEYSPACE, key, row).await;
    actor
}

#[tokio::test]
async fn stopped_account_stays() {
    // The upkeep pauses a live applet whose account a person switched off, and only an
    // administrator starts it again. An account that the applet itself stopped comes back.
    let (context, applet, approver) = live_applet().await;
    let node = applet.host_node;
    let actor = enable_applets(&context, &approver, node).await;
    let account = applet.account.unwrap();
    let stop = || {
        AccountStatusOperation::new(AccountStatusConfig {
            actor: actor.clone(),
            auth_context: approver.clone(),
            target: account,
            active: false,
            now: 1,
        })
    };
    let stored = async || {
        let key = account.to_bytes().to_vec();
        let row = read_value(&context.storage_handle, USER_KEYSPACE, key).await;
        User::from_bytes(&row.unwrap()).unwrap()
    };
    let sync = async |applet: &Applet| {
        let sync = SyncIdentityOperation::new(applet, (node, approver.realm_id));
        drive(sync, &context).await.unwrap()
    };
    drive(stop().by_install(), &context).await.unwrap();
    assert_eq!(sync(&applet).await.lifecycle, Lifecycle::Live);
    assert!(!stored().await.is_deactivated(), "a start that broke off");

    drive(stop(), &context).await.unwrap();
    let paused = sync(&applet).await;
    assert_eq!(
        (paused.lifecycle, paused.role_id),
        (Lifecycle::Paused, None)
    );
    assert!(stored().await.off_by_hand());
    assert_eq!(sync(&paused).await, paused, "a second pass changes nothing");

    let writer = UserId::local(Ulid::from_bytes([7; 16]), approver.realm_id);
    replace_admin(&context, &applet, approver.user_id, writer).await;
    let resume = |person: UserId| {
        let auth = AuthContext::new(person, person.realm_id);
        ChangeAppletOperation::new(&auth, (applet.applet_id, None), AppletChange::Resume, node)
    };
    let refused = drive(resume(writer), &context).await;
    assert_eq!(refused, Err(AppletError::Forbidden));
    assert!(stored().await.is_deactivated());
    let started = drive(resume(approver.user_id), &context).await.unwrap();
    assert_eq!(started.lifecycle, Lifecycle::Live);
    assert!(started.role_id.is_some() && !stored().await.is_deactivated());
}

#[tokio::test]
async fn left_approver_stops() {
    // One pass pauses the applet of an account that a person switched off and ends its role, also
    // when its approver is no administrator any more.
    let (context, applet, approver) = live_applet().await;
    let node = applet.host_node;
    let stop = AccountStatusOperation::new(AccountStatusConfig {
        actor: enable_applets(&context, &approver, node).await,
        auth_context: approver.clone(),
        target: applet.account.unwrap(),
        active: false,
        now: 1,
    });
    drive(stop, &context).await.unwrap();
    let person = |seed| UserId::local(Ulid::from_bytes([seed; 16]), approver.realm_id);
    replace_admin(&context, &applet, person(6), person(7)).await;
    let sync = SyncIdentityOperation::new(&applet, (node, approver.realm_id));
    let paused = drive(sync, &context).await.unwrap();
    assert_eq!(
        (paused.lifecycle, paused.role_id),
        (Lifecycle::Paused, None)
    );
}

#[tokio::test]
async fn resume_replaces_approver() {
    // Only an administrator starts an applet again whose approver left, and becomes the approver.
    let (context, applet, approver) = live_applet().await;
    let (realm, node) = (approver.realm_id, applet.host_node);
    enable_applets(&context, &approver, node).await;
    let person = |seed| AuthContext::new(UserId::local(Ulid::from_bytes([seed; 16]), realm), realm);
    let (admin, writer) = (person(6), person(7));
    let change = |auth: &AuthContext, change| {
        ChangeAppletOperation::new(auth, (applet.applet_id, None), change, node)
    };
    let approved_by = |applet: &Applet| applet.version(1).unwrap().approved_by;

    let steps = change(&approver, AppletChange::Pause);
    drive(steps, &context).await.unwrap();
    let kept = drive(change(&approver, AppletChange::Resume), &context).await;
    assert_eq!(approved_by(&kept.unwrap()), Some(approver.user_id));

    replace_admin(&context, &applet, admin.user_id, writer.user_id).await;
    let paused = drive(change(&writer, AppletChange::Pause), &context).await;
    let paused = paused.unwrap();
    let refused = drive(change(&writer, AppletChange::Resume), &context).await;
    assert_eq!(refused, Err(AppletError::Forbidden));
    let read = AppletAccessOperation::new(&writer, applet.applet_id, Need::Read);
    assert_eq!(drive(read, &context).await, Ok(paused));

    let resumed = drive(change(&admin, AppletChange::Resume), &context).await;
    let resumed = resumed.unwrap();
    assert_eq!(resumed.lifecycle, Lifecycle::Live);
    assert_eq!(approved_by(&resumed), Some(admin.user_id));
    assert!(resumed.account.is_some() && resumed.role_id.is_some());
}

#[tokio::test]
async fn removed_role_ends() {
    // An applet whose role an administrator removed by hand can still be paused.
    use aruna_ops_identity::groups::remove_role::{RemoveGroupConfig, RemoveGroupOperation};
    let (context, applet, approver) = live_applet().await;
    let remove = RemoveGroupOperation::new(RemoveGroupConfig {
        auth_context: approver.clone(),
        actor: Actor {
            node_id: applet.host_node,
            user_id: approver.user_id,
            realm_id: approver.realm_id,
        },
        realm_id: approver.realm_id,
        group_id: applet.group_id,
        role_id: applet.role_id.unwrap(),
    });
    drive(remove, &context).await.unwrap();
    let target = (applet.applet_id, None);
    let pause =
        ChangeAppletOperation::new(&approver, target, AppletChange::Pause, applet.host_node);
    let paused = drive(pause, &context).await.unwrap();
    assert_eq!(paused.role_id, None);
}

async fn rights_end(pruned: bool) {
    let (context, mut synced, approver) = live_applet().await;
    let (realm, node) = (approver.realm_id, synced.host_node);
    let applet = synced.clone();
    let storage = &context.storage_handle;
    let role_id = synced.role_id.unwrap();
    let admin = AuthContext::new(UserId::local(Ulid::from_bytes([6; 16]), realm), realm);
    replace_admin(&context, &applet, admin.user_id, approver.user_id).await;
    let key = applet.group_id.to_bytes().to_vec();

    let target = (applet.applet_id, None);
    let pause = ChangeAppletOperation::new(&admin, target, AppletChange::Pause, node);
    let paused = match pruned {
        true => {
            synced.lifecycle = Lifecycle::Paused;
            synced.live = None;
            synced.versions.clear();
            write_entries(storage, record_rows(&synced).unwrap()).await;
            let sync = SyncIdentityOperation::new(&synced, (node, realm));
            drive(sync, &context).await
        }
        false => drive(pause, &context).await,
    };
    assert_eq!(paused.map(|applet| applet.role_id), Ok(None));
    let row = read_value(storage, AUTH_KEYSPACE, key).await;
    let auth = GroupAuthorizationDocument::from_bytes(&row.unwrap()).unwrap();
    assert!(!auth.roles.contains_key(&role_id));
}
