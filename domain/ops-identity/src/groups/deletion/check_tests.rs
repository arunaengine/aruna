//! Checks deletion blockers without network peers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::check::CheckOperation;
use super::check::{CheckNodeOperation, ScanOperation};
use crate::tests::deletion::{Fixture, buckets, node, read, write};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{GROUP_DELETE_KEYSPACE, GROUP_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::group_delete::GroupDeletionError;
use aruna_core::structs::identity::group_delete::MembershipFence;
use aruna_core::structs::identity::realm::{RealmId, RealmNodeKind};
use aruna_core::user::id::UserId;
use aruna_runner::driver::drive;
use std::sync::Arc;
use std::time::SystemTime;
use ulid::Ulid;

fn keyspaces(fixture: &Fixture) -> usize {
    let database = fixture.context.storage_handle.database().unwrap();
    database.keyspace_names().unwrap().len()
}

fn stranger(fixture: &Fixture) -> AuthContext {
    let mut auth = fixture.auth.clone();
    auth.user_id = UserId::local(Ulid::from_bytes([8; 16]), auth.realm_id);
    auth
}

fn blocked(names: &[&str], more: bool, hidden: u64) -> Result<(), GroupDeletionError> {
    Err(GroupDeletionError::NotEmpty {
        kinds: vec!["S3 buckets".into()],
        buckets: names.iter().map(|name| name.to_string()).collect(),
        more,
        hidden,
    })
}

#[tokio::test]
async fn check_changes_nothing() {
    let fixture = Fixture::new(&[1]).await;
    let group_id = fixture.plan.group_id;
    let before = keyspaces(&fixture);
    assert_eq!(
        drive(
            ScanOperation::new(&fixture.auth, group_id, node(1)),
            &fixture.context
        )
        .await,
        Ok(())
    );
    assert_eq!(keyspaces(&fixture), before);
    buckets(&fixture, 1, &["shown", "hidden"]).await;
    let before = keyspaces(&fixture);
    // The denied name is dropped and counted as hidden.
    assert_eq!(
        drive(
            ScanOperation::new(&fixture.auth, group_id, node(1)),
            &fixture.context
        )
        .await,
        blocked(&["shown"], false, 1)
    );
    let fence = MembershipFence::key(fixture.plan.realm_id).to_vec();
    for key in [group_id.to_bytes().to_vec(), fence] {
        assert!(
            read(&fixture.context, GROUP_DELETE_KEYSPACE, key)
                .await
                .is_none()
        );
    }
    assert_eq!(keyspaces(&fixture), before);
}

#[tokio::test]
async fn check_names_buckets() {
    let fixture = Fixture::new(&[1]).await;
    let group_id = fixture.plan.group_id;
    buckets(&fixture, 1, &["b-1", "b-2"]).await;
    assert_eq!(
        drive(
            ScanOperation::new(&fixture.auth, group_id, node(1)),
            &fixture.context
        )
        .await,
        blocked(&["b-1", "b-2"], false, 0)
    );
    buckets(&fixture, 1, &["b-3", "b-4", "b-5", "b-6"]).await;
    assert_eq!(
        drive(
            ScanOperation::new(&fixture.auth, group_id, node(1)),
            &fixture.context
        )
        .await,
        blocked(&["b-1", "b-2", "b-3", "b-4", "b-5"], true, 0)
    );
}

#[tokio::test]
async fn check_refuses_strangers() {
    let fixture = Fixture::new(&[1]).await;
    let group_id = fixture.plan.group_id;
    let config = fixture.config.clone();
    let auth = fixture.auth.clone();
    let outsider = stranger(&fixture);
    let context = Arc::new(fixture.context);
    assert_eq!(
        drive(
            CheckNodeOperation::new(&config, &outsider, group_id, node(1)),
            &context
        )
        .await,
        Err(GroupDeletionError::Unauthorized)
    );
    assert_eq!(
        drive(
            CheckNodeOperation::new(&config, &auth, group_id, node(1)),
            &context
        )
        .await,
        Ok(())
    );
}

#[tokio::test]
async fn check_scans_devices() {
    let fixture = Fixture::new(&[1]).await;
    let group_id = fixture.plan.group_id;
    buckets(&fixture, 1, &["owned"]).await;
    let event = fixture
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::Delete {
            key_space: GROUP_KEYSPACE,
            key: group_id.to_bytes().to_vec().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::DeleteResult { .. })
    ));
    let auth = stranger(&fixture);
    let mut config = fixture.config.clone();
    let context = Arc::new(fixture.context);
    // A server without the group row refuses, as Prepare does.
    assert!(matches!(
        drive(
            CheckNodeOperation::new(&config, &auth, group_id, node(1)),
            &context
        )
        .await,
        Err(GroupDeletionError::Unavailable(_))
    ));
    config.nodes[0].kind = RealmNodeKind::User {
        owner: auth.user_id,
    };
    // A device without the row still scans; the stranger may not read the name.
    assert_eq!(
        drive(
            CheckNodeOperation::new(&config, &auth, group_id, node(1)),
            &context
        )
        .await,
        blocked(&[], false, 1)
    );
}

#[test]
fn check_scans_snapshot() {
    // Every table is paged in one read snapshot; empty pages throughout end the check.
    let realm_id = RealmId::from_bytes([1; 32]);
    let group_id = Ulid::from_bytes([4; 16]);
    let mut check = CheckOperation::new(group_id, realm_id, node(1), SystemTime::UNIX_EPOCH);
    assert_eq!(check.transaction(), TransactionMode::ReadSnapshot);
    let mut turn = check.first();
    while let Ok(Next::Call(IoCall::Page { .. })) = turn {
        turn = check.next(IoResult::Page {
            rows: Vec::new(),
            next: None,
        });
    }
    assert_eq!(turn, Ok(Next::Done(())));
}

#[tokio::test]
async fn finished_jobs_pass() {
    // A purge job a bucket delete leaves behind must not block the group until it expires.
    use aruna_core::keyspaces::JOB_KEYSPACE;
    use aruna_core::structs::execution::job::identity::{JobId, JobState};
    use aruna_core::structs::execution::job::input::{
        ImportMetadataTarget, ImportRoCrateSource, ImportRoCrateSpec, ImportRoCrateTarget,
        JobPayload, RoCrateLimits,
    };
    use aruna_core::structs::execution::job::local::JobRecord;
    use aruna_core::structs::placement::record::FIRST_GRANTABLE_HANDLE;
    use aruna_core::structured_id::{BucketId, PlacementHandle};
    let fixture = Fixture::new(&[1]).await;
    let group_id = fixture.plan.group_id;
    let job_id = JobId::from_parts(
        1_000,
        PlacementHandle::new(FIRST_GRANTABLE_HANDLE).unwrap(),
        BucketId::new(0).unwrap(),
        0,
    )
    .unwrap();
    let payload = JobPayload::ImportRoCrate(ImportRoCrateSpec {
        auth_context: fixture.auth.clone(),
        source: ImportRoCrateSource::Upload {
            upload_id: Ulid::from_bytes([3; 16]),
        },
        target: ImportRoCrateTarget {
            bucket: "target".to_string(),
            prefix: "crate".to_string(),
        },
        metadata: ImportMetadataTarget {
            group_id,
            path: "crate".to_string(),
            public: false,
        },
        limits: RoCrateLimits::default(),
        document_id: Ulid::from_bytes([5; 16]),
    });
    let mut record = JobRecord::new(
        job_id,
        payload,
        fixture.auth.user_id,
        node(1),
        1_000,
        1_000,
        None,
    );
    let key = job_id.to_bytes().to_vec();
    let blocked = || Err(super::tests::empty("job records"));
    // A job that used up its attempts without a known outcome never starts again.
    for (state, exhausted, expected) in [
        (JobState::Queued, false, blocked()),
        (JobState::Indeterminate, false, blocked()),
        (JobState::Indeterminate, true, Ok(())),
        (JobState::Succeeded, false, Ok(())),
    ] {
        record.state = state;
        record.locally_exhausted = exhausted;
        write(
            &fixture.context,
            JOB_KEYSPACE,
            key.clone(),
            record.to_bytes().unwrap(),
        )
        .await;
        assert_eq!(
            drive(
                ScanOperation::new(&fixture.auth, group_id, node(1)),
                &fixture.context
            )
            .await,
            expected
        );
    }
}

async fn scan(fixture: &Fixture) -> Result<(), GroupDeletionError> {
    let scan = ScanOperation::new(&fixture.auth, fixture.plan.group_id, node(1));
    drive(scan, &fixture.context).await
}

async fn drop_row(fixture: &Fixture, key_space: &'static str, key: Vec<u8>) {
    let effect = StorageEffect::Delete {
        key_space,
        key: key.into(),
        txn_id: None,
    };
    let event = fixture
        .context
        .storage_handle
        .send_storage_effect(effect)
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::DeleteResult { .. })
    ));
}

#[tokio::test]
async fn owned_work_blocks() {
    use aruna_core::automation::keys::group_auto_key;
    use aruna_core::keyspaces::*;
    use aruna_core::structs::execution::workflow::*;
    let fixture = Fixture::new(&[1]).await;
    let (mine, other) = (fixture.plan.group_id, Ulid::from_bytes([6; 16]));
    let id = Ulid::from_bytes([7; 16]);
    let workflow = |group_id| WorkflowRecord {
        workflow_id: id,
        group_id,
        name: "align".into(),
        description: None,
        language: StoredWorkflowLanguage::Nextflow,
        visibility: WorkflowVisibility::Group,
        version_count: 1,
        edam_formats: Vec::new(),
        created_by: fixture.auth.user_id,
        created_at_ms: 1,
        updated_at_ms: 1,
        automation_id: None,
    };
    let tool = |group_id| ToolRecord {
        tool_id: "reverse".into(),
        version: "1".into(),
        group_id,
        title: "Reverse".into(),
        curation: ToolCuration::Unchecked,
        definition: "{}".into(),
        files: Vec::new(),
        created_by: fixture.auth.user_id,
        created_at_ms: 1,
    };
    let rows = |group_id| {
        [
            (
                "workflows",
                WORKFLOW_KEYSPACE,
                workflow_key(id),
                workflow(group_id).to_bytes().unwrap(),
            ),
            (
                "workflow tools",
                WORKFLOW_TOOL_KEYSPACE,
                tool_key("reverse", "1", group_id),
                tool(group_id).to_bytes().unwrap(),
            ),
            (
                "automations",
                AUTOMATIONS_KEYSPACE,
                group_auto_key(group_id, id),
                Vec::new(),
            ),
        ]
    };
    for (_, space, key, value) in rows(other) {
        write(&fixture.context, space, key.to_vec(), value).await;
    }
    assert_eq!(scan(&fixture).await, Ok(()), "rows of another group");
    for (kind, space, key, value) in rows(mine) {
        write(&fixture.context, space, key.to_vec(), value).await;
        assert_eq!(scan(&fixture).await, Err(super::tests::empty(kind)));
        drop_row(&fixture, space, key.to_vec()).await;
    }
    assert_eq!(scan(&fixture).await, Ok(()), "every row is gone again");
}

#[tokio::test]
async fn standing_applets_block() {
    use aruna_core::applet::record::{Access, Applet, Embedding, Grants, Lifecycle, applet_key};
    use aruna_core::keyspaces::APPLETS_KEYSPACE;
    let fixture = Fixture::new(&[1]).await;
    let mut applet = Applet {
        applet_id: Ulid::from_bytes([7; 16]),
        group_id: fixture.plan.group_id,
        name: "Bakta".into(),
        slug: "bakta".into(),
        host: "bakta.apps.example.org".into(),
        repository: None,
        host_node: node(1),
        lifecycle: Lifecycle::Paused,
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
        created_by: fixture.auth.user_id,
        created_at_ms: 1,
        revision: 1,
        automations: Vec::new(),
    };
    let blocks = Err(super::tests::empty("applets"));
    // Only its host node changes an applet, so a copy elsewhere could never be cleared.
    for (lifecycle, host, expected) in [
        (Lifecycle::Paused, 1, blocks),
        (Lifecycle::Paused, 2, Ok(())),
        (Lifecycle::TakenDown, 1, Ok(())),
    ] {
        applet.lifecycle = lifecycle;
        applet.host_node = node(host);
        let key = applet_key(applet.applet_id).to_vec();
        let value = applet.to_bytes().unwrap();
        write(&fixture.context, APPLETS_KEYSPACE, key, value).await;
        assert_eq!(scan(&fixture).await, expected, "{lifecycle:?} on {host}");
    }
}

#[tokio::test]
async fn group_secrets_block() {
    use crate::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
    use crate::secrets::SecretChange;
    use crate::secrets::owner::{OwnerChange, OwnerSecretOperation};
    use aruna_core::compute::Secret;
    use aruna_core::secret_registers::SecretOwner;
    use aruna_core::secrets::{SecretFields, SecretKind, SecretName};
    let fixture = Fixture::new(&[1]).await;
    let realm = CreateRealmConfig {
        actor: fixture.actor.clone(),
        realm_description: "Realm".into(),
        oidc_providers: Vec::new(),
        node_location: None,
        node_weight: None,
        node_labels: Default::default(),
    };
    let context = aruna_runner::testing::memory_context();
    drive(CreateRealmOperation::new(realm), &context)
        .await
        .unwrap();
    let name = SecretName::try_from("catalog-key".to_string()).unwrap();
    let create = SecretChange::Create {
        name: name.clone(),
        kind: SecretKind::parse("bearer").unwrap(),
        description: "Catalog".into(),
        settings: Default::default(),
        uses: Vec::new(),
        fields: SecretFields::new([("token".to_string(), Secret::new("value"))].into()),
    };
    let delete = SecretChange::Delete {
        name,
        expected: None,
    };
    let blocks = || Err(super::tests::empty("group secrets"));
    let other = Ulid::from_bytes([6; 16]);
    for (seed, group_id, change, expected) in [
        (1, other, create.clone(), Ok(())),
        (2, fixture.plan.group_id, create, blocks()),
        (3, fixture.plan.group_id, delete, Ok(())),
    ] {
        let change = OwnerChange {
            realm_id: fixture.actor.realm_id,
            node_id: fixture.actor.node_id,
            owner: SecretOwner::Group(group_id),
            actor: fixture.actor.user_id,
            change,
            readable: false,
            now_ms: seed,
            write_ids: [1, 2, 3].map(|part| Ulid::from_parts(seed, part)),
        };
        drive(OwnerSecretOperation::new(change), &context)
            .await
            .unwrap();
        let scan = ScanOperation::new(&fixture.auth, fixture.plan.group_id, node(1));
        assert_eq!(drive(scan, &context).await, expected, "step {seed}");
    }
}
