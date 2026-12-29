//! Tests workflow vault secret release and rule enforcement.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use super::super::fixtures::{record, spec};
use super::super::prepare::PrepareAttemptOperation;
use super::*;
use aruna_core::keyspaces::USER_KEYSPACE;
use aruna_core::node::vault::NodeVaultKey;
use aruna_core::realm_vault::RealmKeys;
use aruna_core::request_policy::PolicyKind;
use aruna_core::secrets::{ResponseExposure, SecretName, UseRule};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::{
    WORKFLOW_RUN_TAG, WORKFLOW_SECRETS_TAG, encode_workflow_secrets,
};
use aruna_core::structs::execution::job::local::JobErrorKind;
use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
use aruna_core::structs::identity::user::User;
use aruna_core::user::id::UserId;
use aruna_core::user::validation::{
    DEACTIVATED_ATTRIBUTE, MERGED_INTO_ATTRIBUTE, SERVICE_GROUP_ATTRIBUTE,
};
use aruna_ops_identity::secrets::SecretChange;
use aruna_ops_identity::secrets::node::{NodeChange, NodeSecretOperation};
use aruna_ops_identity::secrets::owner::{OwnerChange, OwnerSecretOperation};
use aruna_runner::driver::drive;
use aruna_test_harness::plugins::{Fixture, REALM_KEY, edit_config};

fn secret_name(name: &str) -> SecretName {
    SecretName::try_from(name.to_string()).unwrap()
}

fn bearer_fields(token: &str) -> SecretFields {
    SecretFields::new(BTreeMap::from([(
        "token".to_string(),
        Secret::new(token.to_string()),
    )]))
}

// Node and user secrets release into `vault_env`, while an unauthorized group secret fails
// permanently and leaves an audit row.
#[tokio::test]
async fn releases_workflow_secrets() {
    let fixture = Fixture::keyed().await;
    fixture
        .ctx
        .storage_handle
        .open_vault(NodeVaultKey::random());
    let realm_key = ed25519_dalek::SigningKey::from_bytes(&REALM_KEY);
    fixture
        .ctx
        .storage_handle
        .open_realm(RealmKeys::derive(&realm_key));
    let ctx = &fixture.ctx;
    let realm_id = fixture.actor.realm_id;
    let node_id = fixture.actor.node_id;
    let group_id = fixture.group_id;
    let user_id = fixture.actor.user_id;
    let workflow_id = Ulid::from_bytes([8; 16]);
    let run = RunIdentity {
        job_id: JobId::from_bytes([7; 16]),
        user_id,
        group_id,
        realm_id,
        node_id,
    };

    let user_create = OwnerChange {
        realm_id,
        node_id,
        owner: SecretOwner::User(user_id),
        actor: user_id,
        change: SecretChange::Create {
            name: secret_name("my-api-key"),
            kind: SecretKind::parse("bearer").unwrap(),
            description: String::new(),
            settings: BTreeMap::new(),
            uses: Vec::new(),
            fields: bearer_fields("user-secret-val"),
        },
        readable: false,
        now_ms: 10,
        write_ids: [
            Ulid::from_parts(10, 1),
            Ulid::from_parts(10, 2),
            Ulid::from_parts(10, 3),
        ],
    };
    drive(OwnerSecretOperation::new(user_create), ctx)
        .await
        .unwrap();

    let node_rule = UseRule {
        consumer: SecretConsumer::Workflow { workflow_id },
        delivery: Delivery::Value,
        origins: Vec::new(),
        paths: Vec::new(),
        methods: Vec::new(),
        response: ResponseExposure::Status,
        groups: vec![group_id],
    };
    let node_create = NodeChange {
        realm_id,
        node_id,
        actor: user_id,
        change: SecretChange::Create {
            name: secret_name("node-token"),
            kind: SecretKind::parse("bearer").unwrap(),
            description: String::new(),
            settings: BTreeMap::new(),
            uses: vec![node_rule],
            fields: bearer_fields("node-secret-val"),
        },
        now_ms: 11,
        write_id: Ulid::from_parts(11, 1),
    };
    drive(NodeSecretOperation::new(node_create), ctx)
        .await
        .unwrap();

    let group_create = OwnerChange {
        realm_id,
        node_id,
        owner: SecretOwner::Group(group_id),
        actor: user_id,
        change: SecretChange::Create {
            name: secret_name("locked-key"),
            kind: SecretKind::parse("bearer").unwrap(),
            description: String::new(),
            settings: BTreeMap::new(),
            uses: Vec::new(),
            fields: bearer_fields("must-not-leak"),
        },
        readable: false,
        now_ms: 12,
        write_ids: [
            Ulid::from_parts(12, 1),
            Ulid::from_parts(12, 2),
            Ulid::from_parts(12, 3),
        ],
    };
    drive(OwnerSecretOperation::new(group_create), ctx)
        .await
        .unwrap();

    let run_id = Ulid::from_bytes([9; 16]);
    let bindings = BTreeMap::from([
        (
            "USER_TOKEN".to_string(),
            TaskSecretBinding {
                workflow_id,
                scope: WorkflowSecretScope::User,
                name: secret_name("my-api-key"),
                field: None,
            },
        ),
        (
            "NODE_TOKEN".to_string(),
            TaskSecretBinding {
                workflow_id,
                scope: WorkflowSecretScope::Node,
                name: secret_name("node-token"),
                field: None,
            },
        ),
    ]);
    // Without a stored run record, release fails closed instead of trusting task tags.
    let missing = drive(ReleaseVaultSecrets::new(run, run_id, bindings.clone()), ctx)
        .await
        .unwrap_err();
    assert!(missing.message.contains("not found"), "{missing:?}");

    let mut valid_record = WorkflowRunRecord {
        run_id,
        realm_id,
        group_id,
        workflow_id,
        workflow_name: "demo".to_string(),
        version: 1,
        lineage: run_id,
        state: aruna_core::structs::execution::workflow_run::RunState::Running,
        node_id,
        created_by: user_id,
        created_at_ms: 10,
        finished_at_ms: None,
        error: None,
        values_json: "{}".to_string(),
        inputs_json: None,
        output: None,
        outputs: Vec::new(),
        provenance_crate: false,
        provenance_document_id: None,
        provenance_status: None,
        last_event_seq: 0,
        local_only: false,
        origin: None,
        parent_job_id: None,
        claim_token_digest: None,
        attempts: 1,
        steps: Vec::new(),
        resumes_run_id: None,
        repeats_run_id: None,
        cache_scope: aruna_core::structs::execution::workflow_run::CacheScope::Run,
        placement_site: None,
        protected: false,
        started_at_ms: Some(10),
        secrets: BTreeMap::from([
            (
                "USER_TOKEN".to_string(),
                aruna_core::structs::execution::workflow_run::WorkflowSecretBinding {
                    scope: WorkflowSecretScope::User,
                    name: secret_name("my-api-key"),
                    field: None,
                },
            ),
            (
                "NODE_TOKEN".to_string(),
                aruna_core::structs::execution::workflow_run::WorkflowSecretBinding {
                    scope: WorkflowSecretScope::Node,
                    name: secret_name("node-token"),
                    field: None,
                },
            ),
            (
                "LOCKED".to_string(),
                aruna_core::structs::execution::workflow_run::WorkflowSecretBinding {
                    scope: WorkflowSecretScope::Group,
                    name: secret_name("locked-key"),
                    field: None,
                },
            ),
        ]),
        path_restrictions: None,
        captured_remote: Vec::new(),
        directory_pins: Vec::new(),
        directory_roots: Vec::new(),
        used_tools: Vec::new(),
        limits: None,
        automation: None,
        applet: None,
        session: None,
        storage_rules: Vec::new(),
        task_bucket: None,
    };
    ctx.storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: WORKFLOW_RUN_KEYSPACE,
            key: run_key(run_id),
            value: valid_record.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;

    let released = drive(ReleaseVaultSecrets::new(run, run_id, bindings.clone()), ctx)
        .await
        .unwrap();
    assert_eq!(released["USER_TOKEN"].expose(), "user-secret-val");
    assert_eq!(released["NODE_TOKEN"].expose(), "node-secret-val");

    // A creator who left the group since does not get the secret of the node any more, and a node
    // that does not hold the roles of the group decides nothing.
    let bound = BTreeMap::from([("NODE_TOKEN".to_string(), bindings["NODE_TOKEN"].clone())]);
    let left = UserId::local(Ulid::from_bytes([99; 16]), realm_id);
    let unheld = Ulid::from_bytes([77; 16]);
    for (user_id, group_id, kind, text) in [
        (left, group_id, JobErrorKind::Permanent, "may no longer run"),
        (user_id, unheld, JobErrorKind::Retryable, "not found"),
    ] {
        let mut record = valid_record.clone();
        (record.created_by, record.group_id) = (user_id, group_id);
        let (key, row) = (run_key(run_id).to_vec(), record.to_bytes().unwrap());
        fixture.write_row(WORKFLOW_RUN_KEYSPACE, key, row).await;
        let run = RunIdentity {
            user_id,
            group_id,
            ..run
        };
        let release = ReleaseVaultSecrets::new(run, run_id, bound.clone());
        let err = drive(release, ctx).await.expect_err("no secret");
        assert_eq!(err.kind, kind, "{err:?}");
        assert!(err.message.contains(text), "{err:?}");
    }
    let (key, row) = (run_key(run_id).to_vec(), valid_record.to_bytes().unwrap());
    fixture.write_row(WORKFLOW_RUN_KEYSPACE, key, row).await;

    // A creator whose account is switched off gets none either, though the role is still there.
    let mark = (DEACTIVATED_ATTRIBUTE.to_string(), "true".to_string());
    let mut user = User {
        user_id,
        name: "member".into(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: [mark].into(),
    };
    let row = user.to_bytes(&fixture.actor).unwrap();
    fixture
        .write_row(USER_KEYSPACE, user_id.to_bytes().to_vec(), row)
        .await;
    let release = ReleaseVaultSecrets::new(run, run_id, bound.clone());
    let err = drive(release, ctx).await.expect_err("no secret");
    assert_eq!(err.kind, JobErrorKind::Permanent, "{err:?}");
    assert!(err.message.contains("is switched off"), "{err:?}");
    // The runs of a merged account and of a paused automation go on, so they still get theirs.
    for (key, value) in [
        (MERGED_INTO_ATTRIBUTE, left.to_string()),
        (SERVICE_GROUP_ATTRIBUTE, group_id.to_string()),
    ] {
        let mut kept = user.clone();
        kept.attributes.insert(key.to_string(), value);
        let row = kept.to_bytes(&fixture.actor).unwrap();
        fixture
            .write_row(USER_KEYSPACE, user_id.to_bytes().to_vec(), row)
            .await;
        let release = ReleaseVaultSecrets::new(run, run_id, bound.clone());
        let released = drive(release, ctx).await.unwrap();
        assert_eq!(released["NODE_TOKEN"].expose(), "node-secret-val", "{key}");
    }
    user.attributes.clear();
    let row = user.to_bytes(&fixture.actor).unwrap();
    fixture
        .write_row(USER_KEYSPACE, user_id.to_bytes().to_vec(), row)
        .await;

    // The rules see the session that started the run, which its job keeps: one that forbids the
    // assistant refuses its run, one that demands the portal lets a run of the portal through.
    let secrets = encode_workflow_secrets(&bound).unwrap();
    let mut spec = spec();
    spec.group_id = group_id;
    spec.tags = BTreeMap::from([
        (WORKFLOW_RUN_TAG.to_string(), run_id.to_string()),
        (WORKFLOW_SECRETS_TAG.to_string(), secrets),
    ]);
    let forbidden = "operation == 'secret.use' && request.session.kind == 'assistant'";
    let demanded = "operation != 'secret.use' || request.session.kind == 'portal'";
    for (rule, expression, kind, allowed) in [
        (PolicyKind::Deny, forbidden, SessionKind::Assistant, false),
        (PolicyKind::Deny, forbidden, SessionKind::Portal, true),
        (PolicyKind::Require, demanded, SessionKind::Assistant, false),
        (PolicyKind::Require, demanded, SessionKind::Portal, true),
    ] {
        fixture.deny(&[expression]).await;
        edit_config(&fixture, |config| config.request_policies[0].kind = rule).await;
        let mut job = record();
        job.session = Some(SessionRef {
            sid: "one".into(),
            kind,
            name: None,
            via: None,
        });
        let held = (Arc::new(spec.clone()), Arc::new(job));
        let prepare = PrepareAttemptOperation::new(run, held, "", None, false);
        match drive(prepare, ctx).await {
            Ok(task) => {
                assert!(allowed, "{kind} gets the secret under {expression}");
                assert_eq!(task.vault_env["NODE_TOKEN"].expose(), "node-secret-val");
            }
            Err(error) => {
                assert!(!allowed, "{kind} under {expression}: {error:?}");
                assert!(error.message.contains("denied by request policy"));
            }
        }
    }
    fixture.deny(&[]).await;

    let denied = BTreeMap::from([(
        "LOCKED".to_string(),
        TaskSecretBinding {
            workflow_id,
            scope: WorkflowSecretScope::Group,
            name: secret_name("locked-key"),
            field: None,
        },
    )]);
    let err = drive(ReleaseVaultSecrets::new(run, run_id, denied), ctx)
        .await
        .unwrap_err();
    assert!(err.message.contains("refused"), "{err:?}");

    // A stored run record must match the claimed workflow and secret bindings.
    valid_record.workflow_id = Ulid::from_bytes([1; 16]);
    valid_record.secrets.clear();
    ctx.storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: WORKFLOW_RUN_KEYSPACE,
            key: run_key(run_id),
            value: valid_record.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
    let forged = BTreeMap::from([(
        "NODE_TOKEN".to_string(),
        TaskSecretBinding {
            workflow_id,
            scope: WorkflowSecretScope::Node,
            name: secret_name("node-token"),
            field: None,
        },
    )]);
    let err = drive(ReleaseVaultSecrets::new(run, run_id, forged), ctx)
        .await
        .unwrap_err();
    assert!(err.message.contains("does not match"), "{err:?}");
}
