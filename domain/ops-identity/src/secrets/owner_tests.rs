//! Tests user and group secret writes, listing, writer eligibility and owner read-back.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use crate::secrets::tests::{create, name, token};
use aruna_core::keyspaces::ADMIN_AUDIT_KEYSPACE;
use aruna_core::realm_vault::RealmSealKey;
use aruna_core::secrets::SecretFields;
use aruna_core::structs::identity::admin_audit::{AuditIndex, audit_prefix};
use aruna_core::structs::identity::auth::Actor;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::memory_context;
use ed25519_dalek::SigningKey;

fn realm_key() -> SigningKey {
    SigningKey::from_bytes(&[5u8; 32])
}

fn actor() -> Actor {
    let realm_id = RealmId::from_bytes(realm_key().verifying_key().to_bytes());
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[3; 32]).public(),
        user_id: UserId::local(Ulid::from_bytes([1u8; 16]), realm_id),
        realm_id,
    }
}

/// A realm whose config made the actor's node a management node.
async fn seeded() -> DriverContext {
    let ctx = memory_context();
    let config = CreateRealmConfig {
        actor: actor(),
        realm_description: "Realm".to_string(),
        oidc_providers: Vec::new(),
        node_location: None,
        node_weight: None,
        node_labels: Default::default(),
    };
    drive(CreateRealmOperation::new(config), &ctx)
        .await
        .unwrap();
    ctx
}

fn group() -> SecretOwner {
    SecretOwner::Group(Ulid::from_bytes([7; 16]))
}

async fn run(
    ctx: &DriverContext,
    owner: SecretOwner,
    change: SecretChange,
    readable: bool,
    seed: u8,
) -> Result<Option<SecretEntry>, OwnerSecretError> {
    let actor = actor();
    let input = OwnerChange {
        realm_id: actor.realm_id,
        node_id: actor.node_id,
        owner,
        actor: actor.user_id,
        change,
        readable,
        now_ms: u64::from(seed),
        write_ids: [1, 2, 3]
            .map(|part| Ulid::from_bytes([seed, part, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0])),
    };
    drive(OwnerSecretOperation::new(input), ctx).await
}

async fn listed(ctx: &DriverContext, owner: SecretOwner) -> Vec<SecretEntry> {
    let operation = OwnerSecretsOperation::new(actor().realm_id, owner, None, 50);
    drive(operation, ctx).await.unwrap().0
}

#[tokio::test]
async fn registers_follow_changes() {
    let ctx = seeded().await;
    let created = run(&ctx, group(), create(), false, 10)
        .await
        .unwrap()
        .unwrap();
    assert!(created.complete());
    assert_eq!(listed(&ctx, group()).await, std::slice::from_ref(&created));
    let again = run(&ctx, group(), create(), false, 11).await;
    assert_eq!(again, Err(ChangeError::Exists.into()));

    let rotate = SecretChange::Rotate {
        name: name(),
        fields: token("canary-5b74"),
        expected: Some(created.revision()),
    };
    let rotated = run(&ctx, group(), rotate, false, 12)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        rotated.info, created.info,
        "a rotation keeps the info register"
    );
    let stale = SecretChange::Replace {
        name: name(),
        description: "New".to_string(),
        settings: Default::default(),
        uses: Vec::new(),
        expected: Some(created.revision()),
    };
    assert_eq!(
        run(&ctx, group(), stale, false, 13).await,
        Err(ChangeError::Stale.into())
    );

    let delete = SecretChange::Delete {
        name: name(),
        expected: None,
    };
    assert_eq!(run(&ctx, group(), delete, false, 14).await, Ok(None));
    assert!(listed(&ctx, group()).await.is_empty());
    // A new create starts a fresh incarnation; the old value never comes back.
    let recreated = run(&ctx, group(), create(), false, 15)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(
        recreated.lifecycle.incarnation,
        created.lifecycle.incarnation
    );
    let shown = format!("{:?}", listed(&ctx, group()).await);
    assert!(!shown.contains("canary"));
}

#[tokio::test]
async fn foreign_writer_ignored() {
    let ctx = seeded().await;
    let created = run(&ctx, group(), create(), false, 10)
        .await
        .unwrap()
        .unwrap();
    // A document stamped by a node the realm never added never counts.
    let mut forged = created.info.clone().unwrap();
    forged.stamp.counter = 99;
    forged.stamp.node_id = iroh::SecretKey::from_bytes(&[8; 32]).public();
    forged.stamp.write_id = Ulid::from_bytes([42; 16]);
    let write = StorageEffect::Write {
        key_space: OWNER_SECRETS_KEYSPACE,
        key: forged.key().into(),
        value: forged.to_bytes().unwrap().into(),
        txn_id: None,
    };
    ctx.storage_handle.send_storage_effect(write).await;
    assert_eq!(listed(&ctx, group()).await, [created]);
}

#[tokio::test]
async fn readback_audits_first() {
    let ctx = seeded().await;
    let owner = SecretOwner::User(actor().user_id);
    let refused = run(&ctx, group(), create(), true, 9).await;
    assert_eq!(refused, Err(aruna_core::secrets::SecretError::Rule.into()));
    run(&ctx, owner, create(), true, 10).await.unwrap();

    let read = ReadbackOperation::new(actor().realm_id, owner, name(), actor().user_id);
    let entry = drive(read, &ctx).await.unwrap();
    let key = RealmSealKey::derive(&realm_key());
    let opened = open_value(&key, &actor().realm_id, &entry).unwrap();
    assert_eq!(SecretFields::decode(&opened).unwrap(), token("canary-5b71"));
    let audit = StorageEffect::Iter {
        key_space: ADMIN_AUDIT_KEYSPACE,
        prefix: Some(audit_prefix(AuditIndex::User(actor().user_id)).into()),
        start: None,
        limit: 10,
        txn_id: None,
    };
    let rows = match ctx.storage_handle.send_storage_effect(audit).await {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values.len(),
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(rows, 2, "the create and the read-back");

    // Group secrets and secrets created unreadable never read back.
    run(&ctx, group(), create(), false, 11).await.unwrap();
    let read = ReadbackOperation::new(actor().realm_id, group(), name(), actor().user_id);
    assert_eq!(drive(read, &ctx).await, Err(OwnerSecretError::NotReadable));
}

fn named(name: &str) -> SecretChange {
    let SecretChange::Create {
        kind,
        description,
        settings,
        uses,
        fields,
        ..
    } = create()
    else {
        unreachable!("create() builds a create change");
    };
    SecretChange::Create {
        name: SecretName::try_from(name.to_string()).unwrap(),
        kind,
        description,
        settings,
        uses,
        fields,
    }
}

#[tokio::test]
async fn pages_skip_deleted() {
    let ctx = seeded().await;
    for (seed, name) in [(10, "a"), (11, "b"), (12, "c")] {
        run(&ctx, group(), named(name), false, seed).await.unwrap();
    }
    for (seed, name) in [(13, "a"), (14, "c")] {
        let delete = SecretChange::Delete {
            name: SecretName::try_from(name.to_string()).unwrap(),
            expected: None,
        };
        run(&ctx, group(), delete, false, seed).await.unwrap();
    }
    let page = |after: Option<&str>| {
        let after = after.map(|name| SecretName::try_from(name.to_string()).unwrap());
        let operation = OwnerSecretsOperation::new(actor().realm_id, group(), after.as_ref(), 1);
        drive(operation, &ctx)
    };
    // Deleted `a` comes first by key; the page still holds the live `b` and ends the listing.
    let (entries, more) = page(None).await.unwrap();
    let names: Vec<_> = entries
        .iter()
        .map(|entry| entry.lifecycle.name.to_string())
        .collect();
    assert_eq!((names, more), (vec!["b".to_string()], false));
    run(&ctx, group(), named("d"), false, 15).await.unwrap();
    let (entries, more) = page(None).await.unwrap();
    assert_eq!((entries.len(), more), (1, true));
    let (entries, more) = page(Some("b")).await.unwrap();
    assert_eq!((entries[0].lifecycle.name.as_str(), more), ("d", false));
}

#[tokio::test]
async fn long_description_refused() {
    let ctx = seeded().await;
    let long = "x".repeat(aruna_core::secrets::MAX_DESCRIPTION + 1);
    let mut change = create();
    if let SecretChange::Create { description, .. } = &mut change {
        *description = long.clone();
    }
    let refused = run(&ctx, group(), change, false, 10).await;
    assert_eq!(refused, Err(SecretError::Description.into()));
    run(&ctx, group(), create(), false, 11).await.unwrap();
    let replace = SecretChange::Replace {
        name: name(),
        description: long,
        settings: Default::default(),
        uses: Vec::new(),
        expected: None,
    };
    let refused = run(&ctx, group(), replace, false, 12).await;
    assert_eq!(refused, Err(SecretError::Description.into()));
    let listed = listed(&ctx, group()).await;
    assert_eq!(listed.len(), 1);
    assert!(
        matches!(&listed[0].info.as_ref().unwrap().body, SecretBody::Info(info) if info.description == "Catalog API")
    );
}

#[tokio::test]
async fn readback_needs_audit() {
    // When the audit row cannot be written, the read-back ends without an entry to open.
    let ctx = seeded().await;
    let owner = SecretOwner::User(actor().user_id);
    run(&ctx, owner, create(), true, 10).await.unwrap();
    let mut read = ReadbackOperation::new(actor().realm_id, owner, name(), actor().user_id);
    let mut next = read.first().unwrap();
    let writes = loop {
        match next {
            Next::Call(IoCall::Effect(effect)) => {
                let Effect::Storage(storage) = *effect else {
                    panic!("only storage effects, got {effect:?}");
                };
                let event = ctx.storage_handle.send_storage_effect(storage).await;
                next = read.next(IoResult::Event(Box::new(event))).unwrap();
            }
            Next::Call(IoCall::Write(writes)) => break writes,
            other => panic!("expected the audit write, got {other:?}"),
        }
    };
    assert!(!writes.is_empty());
    let refused = read.next(IoResult::Values(Vec::new()));
    assert!(matches!(refused, Err(OwnerSecretError::Storage(_))));
}

#[tokio::test]
async fn group_widening_notified() {
    use aruna_core::keyspaces::{AUTH_KEYSPACE, NOTIFICATION_OUTBOX_KEYSPACE};
    use aruna_core::secrets::{Delivery, ResponseExposure, SecretConsumer, UseRule};
    use aruna_core::structs::identity::group::GroupAuthorizationDocument;
    let ctx = seeded().await;
    let group_id = Ulid::from_bytes([7; 16]);
    let auth =
        GroupAuthorizationDocument::default_group_doc(actor().user_id, actor().realm_id, group_id);
    let write = StorageEffect::Write {
        key_space: AUTH_KEYSPACE,
        key: group_id.to_bytes().to_vec().into(),
        value: auth.to_bytes(&actor()).unwrap().into(),
        txn_id: None,
    };
    ctx.storage_handle.send_storage_effect(write).await;
    let rule = UseRule {
        consumer: SecretConsumer::Plugin {
            plugin_id: "announcer".to_string(),
            install_id: Ulid::from_bytes([3; 16]),
        },
        delivery: Delivery::Inject,
        origins: vec!["https://api.example.org".to_string()],
        paths: Vec::new(),
        methods: Vec::new(),
        response: ResponseExposure::Status,
        groups: Vec::new(),
    };
    let SecretChange::Create {
        name,
        kind,
        description,
        settings,
        fields,
        ..
    } = create()
    else {
        unreachable!("create() builds a create change");
    };
    let change = SecretChange::Create {
        name,
        kind,
        description,
        settings,
        uses: vec![rule],
        fields,
    };
    run(&ctx, group(), change, false, 10).await.unwrap();
    let iter = StorageEffect::Iter {
        key_space: NOTIFICATION_OUTBOX_KEYSPACE,
        prefix: None,
        start: None,
        limit: 10,
        txn_id: None,
    };
    let rows = match ctx.storage_handle.send_storage_effect(iter).await {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values.len(),
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(rows, 1, "the one group admin is told");
}

#[tokio::test]
async fn removed_node_refused() {
    // A node outside the realm's open writer intervals refuses every secret change instead of
    // writing ignored documents and reporting success.
    let ctx = seeded().await;
    let created = run(&ctx, group(), create(), false, 10)
        .await
        .unwrap()
        .unwrap();
    let outside = iroh::SecretKey::from_bytes(&[8; 32]).public();
    let attempt = |change, seed: u8| {
        let actor = actor();
        let input = OwnerChange {
            realm_id: actor.realm_id,
            node_id: outside,
            owner: group(),
            actor: actor.user_id,
            change,
            readable: false,
            now_ms: u64::from(seed),
            write_ids: [1, 2, 3].map(|part| {
                Ulid::from_bytes([seed, part, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0])
            }),
        };
        drive(OwnerSecretOperation::new(input), &ctx)
    };
    let replace = SecretChange::Replace {
        name: name(),
        description: "Changed".to_string(),
        settings: Default::default(),
        uses: Vec::new(),
        expected: None,
    };
    let rotate = SecretChange::Rotate {
        name: name(),
        fields: token("canary-5b79"),
        expected: None,
    };
    let delete = SecretChange::Delete {
        name: name(),
        expected: None,
    };
    for (change, seed) in [
        (named("second"), 11),
        (replace, 12),
        (rotate, 13),
        (delete, 14),
    ] {
        assert_eq!(
            attempt(change, seed).await,
            Err(OwnerSecretError::NotMember)
        );
    }
    assert_eq!(listed(&ctx, group()).await, [created]);
    let audit = StorageEffect::Iter {
        key_space: ADMIN_AUDIT_KEYSPACE,
        prefix: Some(audit_prefix(AuditIndex::Realm).into()),
        start: None,
        limit: 10,
        txn_id: None,
    };
    let rows = match ctx.storage_handle.send_storage_effect(audit).await {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values.len(),
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(rows, 1, "refused writes add no audit row");
}
