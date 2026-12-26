//! Tests how one change moves an applet record and its host rows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::applet::record::{Embedding, Lifecycle, PinnedObject};
use aruna_core::structs::identity::realm::RealmId;

fn user(seed: u8) -> UserId {
    UserId::new(Ulid::from_bytes([seed; 16]), RealmId([2; 32]))
}

fn node() -> NodeId {
    iroh::SecretKey::from_bytes(&[1; 32]).public()
}

pub(crate) fn version(number: u32) -> VersionRef {
    VersionRef {
        version: number,
        commit: Some("abc".into()),
        manifest: PinnedObject {
            node: node(),
            bucket: "applets".into(),
            key: format!("{number}/manifest.json"),
            version_id: "v".into(),
            blake3: "00".into(),
        },
        state: VersionState::Private,
        created_by: user(1),
        created_at_ms: 1,
        approved_by: None,
    }
}

pub(crate) fn applet() -> Applet {
    Applet {
        applet_id: Ulid::from_bytes([3; 16]),
        group_id: Ulid::from_bytes([4; 16]),
        name: "Bakta".into(),
        slug: "bakta".into(),
        host: "bakta.apps.example.org".into(),
        repository: None,
        host_node: node(),
        lifecycle: Lifecycle::Private,
        access: Access::Private,
        live: None,
        versions: Vec::new(),
        drafts: Vec::new(),
        grants: Grants::default(),
        embedding: Embedding::default(),
        guests: None,
        domains: Vec::new(),
        pending: None,
        account: None,
        role_id: None,
        visitor_salt: [7; 32],
        created_by: user(1),
        created_at_ms: 1,
        revision: 1,
        automations: Vec::new(),
    }
}

#[test]
fn versions_go_live() {
    let mut applet = applet();
    let stale = apply(
        &mut applet,
        AppletChange::AddVersion(Box::new(version(2))),
        user(1),
        5,
    );
    assert!(matches!(stale, Err(AppletError::Conflict(_))));
    apply(
        &mut applet,
        AppletChange::AddVersion(Box::new(version(1))),
        user(1),
        5,
    )
    .unwrap();
    let request = AppletChange::RequestApproval {
        version: 1,
        access: Access::Public,
        grants: Grants::default(),
        origins: vec!["https://lab.org".into()],
    };
    apply(&mut applet, request, user(1), 6).unwrap();
    apply(
        &mut applet,
        AppletChange::Approve { version: 1 },
        user(2),
        7,
    )
    .unwrap();
    assert_eq!(
        (applet.lifecycle, applet.access),
        (Lifecycle::Live, Access::Public)
    );
    assert_eq!(applet.embedding.origins, vec!["https://lab.org"]);
    assert_eq!(applet.revision, 4);
    assert_eq!(AppletChange::Approve { version: 1 }.need(), Need::Publish);
    assert_eq!(AppletChange::Pause.need(), Need::Write);
}

// Removing an origin or switching embedding applies at once; adding an origin needs approval.
#[test]
fn origins_need_approval() {
    let mut applet = applet();
    applet.embedding.origins = vec!["https://a.org".into(), "https://b.org".into()];
    let add = AppletChange::Embedding {
        enabled: true,
        origins: vec!["https://c.org".into()],
    };
    assert!(matches!(
        apply(&mut applet, add, user(1), 1),
        Err(AppletError::Invalid(_))
    ));
    let narrow = AppletChange::Embedding {
        enabled: true,
        origins: vec!["https://b.org".into()],
    };
    apply(&mut applet, narrow, user(1), 1).unwrap();
    assert!(applet.embedding.enabled);
    assert_eq!(applet.embedding.origins, vec!["https://b.org"]);
}

// A domain gets its host row once a check passes and loses it on suspension or removal.
#[test]
fn domains_move_hosts() {
    let mut applet = applet();
    let host = "bakta.lab.org".to_string();
    let add = AppletChange::AddDomain {
        host: host.clone(),
        nonce: "00".into(),
    };
    assert_eq!(
        apply(&mut applet, add.clone(), user(1), 1).unwrap(),
        HostMoves::default()
    );
    assert!(matches!(
        apply(&mut applet, add, user(1), 1),
        Err(AppletError::Conflict(_))
    ));
    let check = |passed| AppletChange::CheckDomain {
        host: host.clone(),
        passed,
    };
    let moves = apply(&mut applet, check(true), user(1), 2).unwrap();
    assert_eq!(moves.add, vec![host.clone()]);
    assert_eq!(
        apply(&mut applet, check(false), user(1), 3).unwrap(),
        HostMoves::default()
    );
    let moves = apply(&mut applet, check(false), user(1), 4).unwrap();
    assert_eq!(moves.remove, vec![host.clone()]);
    let remove = AppletChange::RemoveDomain { host: host.clone() };
    assert_eq!(
        apply(&mut applet, remove.clone(), user(1), 5)
            .unwrap()
            .remove,
        vec![host]
    );
    assert_eq!(
        apply(&mut applet, remove, user(1), 5),
        Err(AppletError::NotFound)
    );
}

#[test]
fn takedown_blocks_versions() {
    let mut applet = applet();
    apply(
        &mut applet,
        AppletChange::TakeDown { version: None },
        user(1),
        1,
    )
    .unwrap();
    let added = apply(
        &mut applet,
        AppletChange::AddVersion(Box::new(version(1))),
        user(1),
        2,
    );
    assert!(matches!(added, Err(AppletError::Conflict(_))));
    for change in [AppletChange::Resume, AppletChange::Guests(None)] {
        let refused = apply(&mut applet, change, user(1), 2);
        assert!(matches!(refused, Err(AppletError::Conflict(_))));
    }
}

// Creation claims the host once and needs WRITE on the group's data; a stale revision is a
// conflict; the group list and the host lookup find the record.
#[tokio::test]
async fn create_claims_host() {
    use crate::applets::create::{CreateAppletOperation, Hosting, NewApplet};
    use crate::applets::reads::{HostLookupOperation, ListAppletsOperation};
    use aruna_runner::driver::drive;

    let context =
        aruna_runner::testing::test_context(aruna_storage::storage::memory::MemoryStorage::open());
    let (realm, group) = (RealmId([5; 32]), Ulid::from_bytes([10; 16]));
    let owner = aruna_runner::testing::seed_access(&context, (realm, group, node()), "/none").await;
    let mut config =
        aruna_core::structs::identity::realm::RealmConfigDocument::new(realm, Vec::new(), 1);
    config.features.insert(
        aruna_core::structs::identity::features::Feature::Applets,
        aruna_core::structs::identity::features::FeatureMode::Scoped {
            default: true,
            groups: Default::default(),
        },
    );
    let actor = aruna_core::structs::identity::auth::Actor {
        node_id: node(),
        user_id: owner.user_id,
        realm_id: realm,
    };
    let _ = context
        .storage_handle
        .send_storage_effect(aruna_core::effects::StorageEffect::Write {
            key_space: aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
            key: realm.as_bytes().to_vec().into(),
            value: config.to_bytes(&actor).unwrap().into(),
            txn_id: None,
        })
        .await;
    let hosting = Hosting {
        node: node(),
        applet_domain: "apps.example.org".into(),
        visitor_salt: [1; 32],
    };
    let request = |slug: &str| NewApplet {
        group_id: group,
        name: "Bakta".into(),
        slug: slug.into(),
        repository: None,
    };
    let create = |auth: &AuthContext, slug: &str| {
        CreateAppletOperation::new(auth, request(slug), hosting.clone())
    };
    let created = drive(create(&owner, "bakta"), &context).await.unwrap();
    assert_eq!(created.host, "bakta.apps.example.org");
    let taken = drive(create(&owner, "bakta"), &context).await;
    assert!(matches!(taken, Err(AppletError::Conflict(_))), "{taken:?}");
    let stranger = AuthContext::new(UserId::new(Ulid::from_bytes([9; 16]), realm), realm);
    let refused = drive(create(&stranger, "other"), &context).await;
    assert_eq!(refused, Err(AppletError::Forbidden));

    let key = (created.applet_id, Some(9));
    let stale = ChangeAppletOperation::new(&owner, key, AppletChange::Reject, node());
    let stale = drive(stale, &context).await;
    assert!(matches!(stale, Err(AppletError::Conflict(_))), "{stale:?}");
    let hidden = ChangeAppletOperation::new(
        &stranger,
        (created.applet_id, None),
        AppletChange::Pause,
        node(),
    );
    assert_eq!(drive(hidden, &context).await, Err(AppletError::NotFound));

    let list = ListAppletsOperation::new(&owner, (group, node()), None, 10);
    let page = drive(list, &context).await.unwrap();
    assert_eq!(page.applets, vec![created.clone()]);
    let found = drive(HostLookupOperation::new("bakta.apps.example.org"), &context).await;
    assert_eq!(
        found.unwrap().map(|(_, applet)| applet.applet_id),
        Some(created.applet_id)
    );
}

// A resume holds only for the applet that was looked at: for one that is paused meanwhile, or that
// the caller expects in another state, nobody has checked who may start it.
#[test]
fn resume_holds_revision() {
    let mut applet = applet();
    applet.grants.read = vec!["/r/g/G/data/n/results/**".into()];
    let mut entry = version(1);
    entry.state = VersionState::Approved;
    entry.approved_by = Some(applet.created_by);
    applet.versions.push(entry);
    applet.live = Some(1);
    let auth = AuthContext::new(user(1), RealmId([5; 32]));
    let resume = |expected| {
        let target = (applet.applet_id, expected);
        ChangeAppletOperation::new(&auth, target, AppletChange::Resume, node())
    };
    for lifecycle in [Lifecycle::Live, Lifecycle::Paused] {
        let mut applet = applet.clone();
        applet.lifecycle = lifecycle;
        let mut change = resume(None);
        change.choose_approver(&applet).unwrap();
        assert_eq!(change.expected, Some(applet.revision));
        assert!(matches!(change.step, ChangeStep::Approver(_)));
        let refused = resume(Some(applet.revision + 1)).choose_approver(&applet);
        assert!(matches!(refused, Err(AppletError::Conflict(_))));
    }
}

#[derive(Debug, PartialEq)]
struct RacingApprove {
    inner: ChangeAppletOperation,
    raced: Option<ChangeAppletOperation>,
    held: Option<IoResult>,
}

impl Operation for RacingApprove {
    type Output = Applet;
    type Error = AppletError;

    fn first(&mut self) -> Result<Next<Applet>, AppletError> {
        self.inner.first()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Applet>, AppletError> {
        if let Some(held) = self.held.take() {
            result.child::<Applet, AppletError>()??;
            return self.inner.next(held);
        }
        if matches!(self.inner.step, ChangeStep::Feature(_))
            && let Some(raced) = self.raced.take()
        {
            self.held = Some(result);
            return Ok(Next::Call(IoCall::child(raced)));
        }
        self.inner.next(result)
    }
}

async fn seed_approval() -> (
    aruna_runner::driver::DriverContext,
    AuthContext,
    Applet,
    RealmId,
    Ulid,
) {
    use crate::applets::create::{CreateAppletOperation, Hosting, NewApplet};
    use aruna_core::keyspaces::{AUTH_KEYSPACE, REALM_CONFIG_KEYSPACE};
    use aruna_core::structs::identity::auth::{Actor, Permission, Role};
    use aruna_core::structs::identity::features::{Feature, FeatureMode};
    use aruna_core::structs::identity::group::GroupAuthorizationDocument;
    use aruna_core::structs::identity::realm::RealmConfigDocument;
    use aruna_runner::driver::drive;
    use aruna_runner::testing::{seed_access, write_value};
    use std::collections::{HashMap, HashSet};

    let context =
        aruna_runner::testing::test_context(aruna_storage::storage::memory::MemoryStorage::open());
    let (realm, group) = (RealmId([6; 32]), Ulid::from_bytes([11; 16]));
    let owner = seed_access(&context, (realm, group, node()), "/none").await;
    let member_id = UserId::local(Ulid::from_bytes([12; 16]), realm);
    let actor = Actor {
        node_id: node(),
        user_id: owner.user_id,
        realm_id: realm,
    };
    let mut group_doc = GroupAuthorizationDocument::default_group_doc(owner.user_id, realm, group);
    let role_id = Ulid::from_parts(7, 7);
    group_doc.roles.insert(
        role_id,
        Role {
            role_id,
            name: "writer".into(),
            permissions: HashMap::from([(
                format!("/{realm}/g/{group}/data/**"),
                Permission::WRITE,
            )]),
            assigned_users: HashSet::from([member_id]),
        },
    );
    write_value(
        &context.storage_handle,
        AUTH_KEYSPACE,
        group.to_bytes().to_vec(),
        group_doc.to_bytes(&actor).unwrap(),
    )
    .await;
    let mut config = RealmConfigDocument::new(realm, Vec::new(), 1);
    config.features.insert(
        Feature::Applets,
        FeatureMode::Scoped {
            default: true,
            groups: Default::default(),
        },
    );
    write_value(
        &context.storage_handle,
        REALM_CONFIG_KEYSPACE,
        realm.as_bytes().to_vec(),
        config.to_bytes(&actor).unwrap(),
    )
    .await;
    let member = AuthContext::new(member_id, realm);
    let hosting = Hosting {
        node: node(),
        applet_domain: "apps.example.org".into(),
        visitor_salt: [1; 32],
    };
    let created = drive(
        CreateAppletOperation::new(
            &member,
            NewApplet {
                group_id: group,
                name: "Bakta".into(),
                slug: "bakta".into(),
                repository: None,
            },
            hosting,
        ),
        &context,
    )
    .await
    .unwrap();
    let add = ChangeAppletOperation::new(
        &member,
        (created.applet_id, None),
        AppletChange::AddVersion(Box::new(version(1))),
        node(),
    );
    drive(add, &context).await.unwrap();
    let pending = ChangeAppletOperation::new(
        &member,
        (created.applet_id, None),
        AppletChange::RequestApproval {
            version: 1,
            access: Access::Public,
            grants: Grants::default(),
            origins: Vec::new(),
        },
        node(),
    );
    let ready = drive(pending, &context).await.unwrap();
    (context, member, ready, realm, group)
}

// Non-admin approval binds the inspected revision so racing grants fail with 409, and
// approving non-empty pending grants directly is refused with 403.
#[tokio::test]
async fn approve_requires_admin() {
    use crate::applets::reads::LoadAppletOperation;
    use aruna_runner::driver::drive;

    let (context, member, ready, realm, group) = seed_approval().await;
    let mut grants = Grants::default();
    grants
        .read
        .push(format!("/{realm}/g/{group}/data/{}/secret/**", node()));
    let raced_request = ChangeAppletOperation::new(
        &member,
        (ready.applet_id, None),
        AppletChange::RequestApproval {
            version: 1,
            access: Access::Public,
            grants,
            origins: Vec::new(),
        },
        node(),
    );
    let approve = ChangeAppletOperation::new(
        &member,
        (ready.applet_id, None),
        AppletChange::Approve { version: 1 },
        node(),
    );
    let raced = RacingApprove {
        inner: approve,
        raced: Some(raced_request),
        held: None,
    };
    let conflict = drive(raced, &context).await;
    assert!(
        matches!(conflict, Err(AppletError::Conflict(_))),
        "{conflict:?}"
    );
    let stored = drive(LoadAppletOperation::new(ready.applet_id), &context)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.lifecycle, Lifecycle::WaitingForApproval);
    assert!(stored.grants.is_empty());

    let direct = ChangeAppletOperation::new(
        &member,
        (ready.applet_id, None),
        AppletChange::Approve { version: 1 },
        node(),
    );
    assert_eq!(drive(direct, &context).await, Err(AppletError::Forbidden));

    let stale = ChangeAppletOperation::new(
        &member,
        (ready.applet_id, Some(stored.revision + 1)),
        AppletChange::Approve { version: 1 },
        node(),
    );
    assert!(matches!(
        drive(stale, &context).await,
        Err(AppletError::Conflict(_))
    ));
}

// A non-admin publisher may still approve a pending version whose grants stay empty.
#[tokio::test]
async fn approve_empty_passes() {
    use aruna_runner::driver::drive;

    let (context, member, ready, _, _) = seed_approval().await;
    let approve = ChangeAppletOperation::new(
        &member,
        (ready.applet_id, None),
        AppletChange::Approve { version: 1 },
        node(),
    );
    let live = drive(approve, &context).await.unwrap();
    assert_eq!(live.lifecycle, Lifecycle::Live);
    assert!(live.grants.is_empty());
}
