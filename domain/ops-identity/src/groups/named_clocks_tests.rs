//! Tests that every operation names what its author knew, so that its changes count on nodes that
//! heard of other changes meanwhile.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::path::Path;

use aruna_core::admin_documents::{
    AdminDocumentClock, AdminDocumentEvent, AdminDocumentTarget, KnownClocks,
};
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord};
use aruna_core::operation::Operation;
use aruna_core::reducer::AdminDocumentState;
use aruna_core::storage_entries::reducer_state_entry;
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{task_context, write_entries};
use aruna_storage::storage::memory::MemoryStorage;
use ulid::Ulid;

use super::applied_rights_tests::{
    Case, GROUP_CHANGES, LocalChange, REALM_CHANGES, batch, change_node, copy_of, counted,
    local_case, receive, remove, restored, sent, set_admin, state_of, two_nodes,
};
use crate::groups::create_group::{CreateGroupConfig, CreateGroupOperation};
use crate::realm::claim_admin::{ClaimInitialInput, ClaimInitialOperation};
use crate::users::account_status::{AccountStatusConfig, AccountStatusOperation};
use crate::users::oidc_user::{ResolveOidcInput, ResolveOidcOperation};
use crate::users::service_account::create::{CreateServiceConfig, CreateServiceOperation};
use crate::users::update_user::{UpdateUserInput, UpdateUserOperation};

const OTHER_CHANGES: [LocalChange; 2] = [
    ("new group", |context, case| {
        let create = CreateGroupOperation::new(CreateGroupConfig {
            actor: case.actor.clone(),
            display_name: "another group".to_string(),
            owner_cap: None,
        });
        Box::pin(async { drive(create, context).await.is_ok() })
    }),
    ("login", |context, case| {
        let user_id = UserId::local(Ulid::generate(), case.actor.realm_id);
        let resolve = ResolveOidcOperation::new(ResolveOidcInput {
            actor: Actor {
                user_id,
                ..case.actor.clone()
            },
            issuer: "https://issuer.example".to_string(),
            subject_id: "new".to_string(),
            name: "Anna".to_string(),
            user_id,
            email_hash: Some("hash".to_string()),
            email: Some("anna@example.org".to_string()),
            create_new: true,
        });
        Box::pin(async { drive(resolve, context).await.is_ok() })
    }),
];

/// Changes of accounts that need the group or the realm role of their author.
pub(super) const ACCOUNT_CHANGES: [LocalChange; 3] = [
    ("service account", |context, case| {
        let create = service_account(&case.actor, case, "another");
        Box::pin(async { drive(create, context).await.is_ok() })
    }),
    ("account status", |context, case| {
        let status = AccountStatusOperation::new(AccountStatusConfig {
            actor: case.actor.clone(),
            auth_context: AuthContext::from(&case.actor),
            target: account(case),
            active: true,
            now: 1,
        });
        Box::pin(async { drive(status, context).await.is_ok() })
    }),
    ("account name", |context, case| {
        let update = UpdateUserOperation::new(UpdateUserInput {
            actor: case.actor.clone(),
            auth_context: AuthContext::from(&case.actor),
            self_realm_id: case.actor.realm_id,
            user_id: account(case).to_string(),
            name: Some("renamed".to_string()),
            set_attributes: Default::default(),
            remove_attributes: Vec::new(),
            system: false,
            alias: None,
            subject: None,
        });
        Box::pin(async { drive(update, context).await.is_ok() })
    }),
];

/// The service account of the group of `case`, which exists from the start.
fn account(case: &Case) -> UserId {
    UserId::local(Ulid::from_parts(6, 6), case.actor.realm_id)
}

pub(super) fn service_account(actor: &Actor, case: &Case, name: &str) -> CreateServiceOperation {
    let first = name == "first";
    let new = UserId::local(Ulid::generate(), actor.realm_id);
    CreateServiceOperation::new(CreateServiceConfig {
        actor: actor.clone(),
        auth_context: AuthContext::from(actor),
        group_id: case.group_id,
        name: name.to_string(),
        user_id: if first { account(case) } else { new },
        install: None,
    })
}

/// The changes of rights, groups and users among `records`, by the topic they go to.
pub(super) fn by_topic(
    records: Vec<DocumentOutboxRecord>,
    case: &Case,
) -> Vec<Vec<DocumentOutboxRecord>> {
    let mut topics: BTreeMap<irokle::TopicId, Vec<DocumentOutboxRecord>> = BTreeMap::new();
    for record in records {
        let topic = (record.target).sync_topic_id(case.actor.realm_id, &record.placement);
        topics.entry(topic).or_default().push(record);
    }
    topics.into_values().collect()
}

fn admin_event(record: &DocumentOutboxRecord) -> &AdminDocumentEvent {
    let DocumentOutboxEvent::AdminOperation { event, .. } = &record.event else {
        panic!("these operations queue admin events");
    };
    event
}

fn named(record: &DocumentOutboxRecord) -> (&AdminDocumentTarget, Option<&KnownClocks>) {
    let event = admin_event(record);
    (&event.target, event.known_clocks.as_ref())
}

/// What a change made on `context` has to name: node changes, realm roles and the group of `case`.
async fn known(context: &DriverContext, case: &Case) -> [AdminDocumentClock; 3] {
    let (realm_id, group_id) = (case.actor.realm_id, case.group_id);
    let config = state_of(context, &AdminDocumentTarget::RealmConfig { realm_id }).await;
    let rights = state_of(context, &AdminDocumentTarget::Realm { realm_id }).await;
    let group = state_of(context, &AdminDocumentTarget::Group { group_id }).await;
    [config.node_clock(), rights.clock, group.clock]
}

// The creation of an account by another node arrived after a caller had found none. It stays as it
// is, and so does what a node took in of an account that is not there yet.
#[tokio::test]
async fn arrived_account_stays() {
    let (base, first, case) = local_case().await;
    let unwritten = copy_of(&base).await;
    let made = service_account(&first, &case, "first");
    let made = drive(made, &base).await.unwrap();
    let context = copy_of(&base).await;
    let again = service_account(&case.actor, &case, "first");
    assert_eq!(drive(again, &context).await, Ok(made));
    let install = CreateServiceOperation::new(CreateServiceConfig {
        actor: case.actor.clone(),
        auth_context: AuthContext::from(&case.actor),
        group_id: case.group_id,
        name: "first".to_string(),
        user_id: account(&case),
        install: Some(Ulid::from_parts(8, 8)),
    });
    let refused = drive(install, &context).await.unwrap_err();
    assert!(CreateServiceOperation::is_conflict(&refused), "{refused}");
    let rows = [&base, &context].map(|context| MemoryStorage::rows(&context.storage_handle));
    assert!(rows[0] == rows[1], "nothing was written");
    let off = AccountStatusOperation::new(AccountStatusConfig {
        actor: first.clone(),
        auth_context: AuthContext::from(&first),
        target: account(&case),
        active: false,
        now: 1,
    });
    drive(off, &context).await.unwrap();
    let again = service_account(&case.actor, &case, "first");
    let refused = drive(again, &context).await.unwrap_err();
    assert!(CreateServiceOperation::is_conflict(&refused), "{refused}");

    let user_id = account(&case);
    let target = AdminDocumentTarget::User { user_id };
    let mut state = AdminDocumentState::new(target.clone());
    state.clock.advance(first.node_id, 3);
    let state = vec![reducer_state_entry(&state).unwrap()];
    write_entries(&unwritten.storage_handle, state).await;
    let created = service_account(&case.actor, &case, "first");
    drive(created, &unwritten).await.unwrap();
    let clock = state_of(&unwritten, &target).await.clock;
    assert_eq!(clock.sequence_for(first.node_id), 3);
}

// Another node has heard that the author lost every role and that its node left the realm. The
// changes made before still count there, because each names the events its author knew. That node
// was restored from a backup, so each change also has a number of its new series.
#[tokio::test]
async fn changes_name_clocks() {
    let (base, first, case) = local_case().await;
    let first_account = service_account(&first, &case, "first");
    drive(first_account, &base).await.unwrap();
    let [nodes, rights, group] = known(&base, &case).await;
    assert!(
        ![&nodes, &rights, &group]
            .iter()
            .any(|clock| clock.origins.is_empty())
    );

    let elsewhere = copy_of(&base).await;
    let removal = remove(&first, case.group_id, case.actor.user_id);
    drive(removal, &elsewhere).await.unwrap();
    let removal = set_admin(&first, case.actor.user_id, false);
    drive(removal, &elsewhere).await.unwrap();
    change_node(&elsewhere, &first, case.actor.node_id, None).await;

    let changes = GROUP_CHANGES
        .iter()
        .chain(&REALM_CHANGES)
        .chain(&ACCOUNT_CHANGES)
        .chain(&OTHER_CHANGES);
    for (name, change) in changes {
        let context = restored(&base, 7).await;
        assert!(change(&context, &case).await, "{name}");
        let records = sent(&base, &context);
        assert!(!records.is_empty(), "{name}");
        for record in &records {
            assert_eq!(admin_event(record).series(), 7, "{name}");
            let expected = match named(record).0 {
                AdminDocumentTarget::Realm { .. } => KnownClocks {
                    nodes: nodes.clone(),
                    ..KnownClocks::default()
                },
                AdminDocumentTarget::User { user_id } => KnownClocks {
                    nodes: nodes.clone(),
                    rights: rights.clone(),
                    group: (*user_id == account(&case) || *name == "service account")
                        .then(|| (case.group_id, group.clone())),
                },
                _ => KnownClocks {
                    nodes: nodes.clone(),
                    rights: rights.clone(),
                    group: None,
                },
            };
            assert_eq!(named(record).1, Some(&expected), "{name}");
        }
        let other = copy_of(&elsewhere).await;
        for records in by_topic(records, &case) {
            let applied = receive(&other, batch(first.realm_id, &records, 2)).await;
            let refused: Vec<_> = applied.rejections.iter().map(|one| &one.reason).collect();
            assert!(refused.is_empty(), "{name}: {refused:?}");
            assert!(counted(&other, &records).await, "{name}");
        }
    }
}

// The first events of a realm name each other too, so a node that gets them in another order waits
// for the one that made the founding node a member. So does the first administrator's claim.
#[tokio::test]
async fn founding_names_clocks() {
    let empty = task_context(MemoryStorage::open());
    let (base, first, ..) = two_nodes().await;
    let one = AdminDocumentClock::default().with_observed(first.node_id, 1);
    let mut groups = 0;
    for record in sent(&empty, &base) {
        match named(&record) {
            (AdminDocumentTarget::RealmConfig { .. }, known) => assert_eq!(known, None),
            (AdminDocumentTarget::Realm { .. }, known) => {
                assert_eq!(known.unwrap().nodes, one);
            }
            (AdminDocumentTarget::Group { .. }, known) => {
                groups += 1;
                assert_eq!(known.unwrap().nodes, one);
                assert_eq!(known.unwrap().rights, one);
            }
            other => panic!("a realm begins without {other:?}"),
        }
    }
    assert!(groups > 0);

    let context = copy_of(&base).await;
    let actor = first.clone();
    let claim = ClaimInitialOperation::new(ClaimInitialInput { actor });
    drive(claim, &context).await.unwrap();
    let realm_id = first.realm_id;
    let config = state_of(&base, &AdminDocumentTarget::RealmConfig { realm_id }).await;
    assert_ne!(config.node_clock(), one, "the second node joined since");
    for record in sent(&base, &context) {
        assert_eq!(named(&record).1.unwrap().nodes, config.node_clock());
    }
}

/// The changes that need no right somebody could take away: they found something new, or a user
/// changes their own account, as with the sign-in that `api-access` attaches.
const UNCHECKED: [&str; 6] = [
    "domain/ops-identity/src/groups/create_group.rs",
    "domain/ops-identity/src/realm/claim_admin.rs",
    "domain/ops-identity/src/realm/create_realm.rs",
    "domain/ops-identity/src/users/merge/stage.rs",
    "domain/ops-identity/src/users/oidc_user.rs",
    "frontends/api-access/src/routes/access/users/merge.rs",
];

// Nothing shows on the node itself when an operation checks its right outside of its write. So a
// source that makes such an event has to use the checked write, and one that changes an account for
// the system has to hand its check over.
#[test]
fn every_change_checked() {
    let own = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = own.ancestors().nth(2).unwrap();
    let unchecked = UNCHECKED.map(|name| root.join(name));
    let mut folders = ["domain", "frontends", "apps"]
        .map(|name| root.join(name))
        .to_vec();
    let (mut makers, mut callers) = (0, 0);
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if path.is_dir() {
                folders.push(path);
            } else if name.ends_with(".rs")
                && !name.ends_with("_tests.rs")
                && !unchecked.contains(&path)
            {
                let source = std::fs::read_to_string(&path).unwrap();
                if source.contains("::known_admin(") {
                    assert!(source.contains("CheckedWrite::new("), "{path:?}");
                    makers += 1;
                }
                if source.contains("UpdateUserOperation::new(") && source.contains("system: true") {
                    assert!(source.contains(".checked("), "{path:?}");
                    callers += 1;
                }
            }
        }
    }
    assert!(makers >= 12 && callers >= 2, "the sources are found");
}
