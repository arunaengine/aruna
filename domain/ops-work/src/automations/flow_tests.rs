//! Tests automation CRUD, revision checks, admin approval, widening, matching and replay.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};

use aruna_core::automation::keys::record_key;
use aruna_core::automation::record::{
    Automation, Lifecycle, PauseReason, Spec, Stage, StageKind, Trigger, When,
};
use aruna_core::automation::scope::{Audience, Scope};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, AUTOMATIONS_KEYSPACE, GROUP_KEYSPACE, REALM_CONFIG_KEYSPACE, USER_KEYSPACE,
};
use aruna_core::plugin_runs::{SourceEvent, journal_entries};
use aruna_core::structs::execution::workflow_run::{
    AutomationOrigin, CacheScope, RunState, WorkflowRunRecord,
};
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission, Role};
use aruna_core::structs::identity::features::{Feature, FeatureMode};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId,
};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::storage::blob::group_permission_path;
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_core::user::validation::{DEACTIVATED_ATTRIBUTE, SERVICE_GROUP_ATTRIBUTE};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::seed_bucket;
use aruna_storage::storage::memory::MemoryStorage;
use byteview::ByteView;
use ulid::Ulid;

use super::change::{
    AutomationChange, CreateAutomationOperation, NewAutomation, WriteAutoOperation,
};
use super::lifecycle::ChangeAutomationOperation;
use super::reads::ListAutosOperation;
use super::upkeep::AutoUpkeepOperation;
use super::{AutomationAccessOperation, AutomationError, Need, automation_auth};

pub(super) struct Env {
    pub(super) ctx: DriverContext,
    pub(super) realm: RealmId,
    pub(super) node: NodeId,
    pub(super) group: GroupId,
    pub(super) owner: AuthContext,
    pub(super) member: AuthContext,
    pub(super) stranger: AuthContext,
}

impl Env {
    pub(super) async fn new() -> Self {
        let ctx = aruna_runner::testing::test_context(MemoryStorage::open());
        let realm = RealmId([9; 32]);
        let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
        let group = Ulid::from_bytes([11; 16]);
        let user = |s: u8| AuthContext::new(UserId::local(Ulid::from_bytes([s; 16]), realm), realm);
        let env = Self {
            ctx,
            realm,
            node,
            group,
            owner: user(1),
            member: user(2),
            stranger: user(3),
        };
        env.seed_auth().await;
        env.set_features(true, true).await;
        env
    }

    pub(super) fn actor(&self) -> Actor {
        Actor {
            node_id: self.node,
            user_id: self.owner.user_id,
            realm_id: self.realm,
        }
    }

    pub(super) async fn write_row(
        &self,
        space: &'static str,
        key: impl Into<ByteView>,
        value: impl Into<ByteView>,
    ) {
        let res = self
            .ctx
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: space,
                key: key.into(),
                value: value.into(),
                txn_id: None,
            })
            .await;
        assert!(matches!(
            res,
            Event::Storage(StorageEvent::WriteResult { .. })
        ));
    }

    pub(super) async fn read_row(&self, space: &'static str, key: &[u8]) -> Option<ByteView> {
        let res = self
            .ctx
            .storage_handle
            .send_storage_effect(StorageEffect::Read {
                key_space: space,
                key: ByteView::from(key.to_vec()),
                txn_id: None,
            })
            .await;
        match res {
            Event::Storage(StorageEvent::ReadResult { value, .. }) => value,
            other => panic!("unexpected read: {other:?}"),
        }
    }

    pub(super) async fn scan_rows(&self, space: &'static str) -> Vec<(ByteView, ByteView)> {
        let res = self
            .ctx
            .storage_handle
            .send_storage_effect(StorageEffect::Iter {
                key_space: space,
                prefix: None,
                start: None,
                limit: 100,
                txn_id: None,
            })
            .await;
        match res {
            Event::Storage(StorageEvent::IterResult { values, .. }) => values,
            other => panic!("unexpected iter: {other:?}"),
        }
    }

    async fn seed_auth(&self) {
        let act = self.actor();
        let rdoc = RealmAuthorizationDocument::default_realm_doc(self.realm)
            .to_bytes(&act)
            .unwrap();
        self.write_row(AUTH_KEYSPACE, self.realm.as_bytes().to_vec(), rdoc)
            .await;
        let mut gauth = GroupAuthorizationDocument::default_group_doc(
            self.owner.user_id,
            self.realm,
            self.group,
        );
        let rid = Ulid::from_bytes([44; 16]);
        let path = format!(
            "{}**",
            group_permission_path(self.realm, self.group, self.node)
        );
        gauth.roles.insert(
            rid,
            Role {
                role_id: rid,
                name: "writer".into(),
                permissions: HashMap::from([(path, Permission::WRITE)]),
                assigned_users: HashSet::from([self.member.user_id]),
            },
        );
        let grp = Group {
            display_name: "lab".into(),
            group_id: self.group,
            realm_id: self.realm,
            roles: gauth.roles.keys().copied().collect(),
            owner: self.owner.user_id,
        };
        self.write_row(
            AUTH_KEYSPACE,
            self.group.to_bytes().to_vec(),
            gauth.to_bytes(&act).unwrap(),
        )
        .await;
        self.write_row(
            GROUP_KEYSPACE,
            self.group.to_bytes().to_vec(),
            grp.to_bytes(&act).unwrap(),
        )
        .await;
    }

    pub(super) async fn group_auth(&self) -> GroupAuthorizationDocument {
        let row = self.read_row(AUTH_KEYSPACE, &self.group.to_bytes()).await;
        GroupAuthorizationDocument::from_bytes(&row.unwrap()).unwrap()
    }

    /// Takes every member out of a role, as an administrator can.
    pub(super) async fn empty_role(&self, role_id: Ulid) {
        let mut auth = self.group_auth().await;
        let role = auth.roles.get_mut(&role_id).unwrap();
        role.assigned_users.clear();
        let row = auth.to_bytes(&self.actor()).unwrap();
        self.write_row(AUTH_KEYSPACE, self.group.to_bytes().to_vec(), row)
            .await;
    }

    /// Makes `admins` the group's only administrators in place of `owner`; a role takes the
    /// admin path away from `denied`.
    pub(super) async fn replace_admins(&self, admins: &[UserId], denied: UserId) {
        let mut auth = self.group_auth().await;
        for role in auth.roles.values_mut().filter(|role| role.name == "admin") {
            role.assigned_users = admins.iter().copied().collect();
        }
        let role_id = Ulid::from_bytes([45; 16]);
        let path = format!("/{}/g/{}/admin", self.realm, self.group);
        let role = Role {
            role_id,
            name: "blocked".into(),
            permissions: HashMap::from([(path, Permission::DENY)]),
            assigned_users: HashSet::from([denied]),
        };
        auth.roles.insert(role_id, role);
        let row = auth.to_bytes(&self.actor()).unwrap();
        self.write_row(AUTH_KEYSPACE, self.group.to_bytes().to_vec(), row)
            .await;
    }

    pub(super) async fn set_features(&self, autos: bool, applets: bool) {
        let mut cfg = RealmConfigDocument::default_for_realm(self.realm, Vec::new());
        let mode = |on| FeatureMode::Scoped {
            default: on,
            groups: BTreeMap::new(),
        };
        cfg.features.insert(Feature::Automations, mode(autos));
        cfg.features.insert(Feature::Applets, mode(applets));
        cfg.features.insert(Feature::Workflows, mode(true));
        self.write_row(
            REALM_CONFIG_KEYSPACE,
            self.realm.as_bytes().to_vec(),
            cfg.to_bytes(&self.actor()).unwrap(),
        )
        .await;
    }

    pub(super) async fn journal(&self, event: &SourceEvent) {
        for (ks, k, v) in journal_entries(event).unwrap() {
            self.write_row(ks, k, v).await;
        }
    }

    pub(super) fn base_spec(&self) -> Spec {
        Spec {
            triggers: vec![Trigger::Manual { form_json: None }],
            conditions: Default::default(),
            stages: vec![Stage {
                name: "alert".into(),
                needs: None,
                when: When::Passed,
                kind: StageKind::Notify {
                    audience: Audience::GroupAdmins,
                    message: "done".into(),
                },
            }],
            scope: Scope {
                audiences: vec![Audience::GroupAdmins],
                ..Scope::default()
            },
        }
    }

    pub(super) fn sample_run(
        &self,
        run_id: Ulid,
        wf_id: Ulid,
        state: RunState,
        origin: Option<AutomationOrigin>,
    ) -> WorkflowRunRecord {
        WorkflowRunRecord {
            run_id,
            realm_id: self.realm,
            group_id: self.group,
            workflow_id: wf_id,
            workflow_name: "wf".into(),
            version: 1,
            lineage: run_id,
            state,
            node_id: self.node,
            created_by: self.owner.user_id,
            created_at_ms: 10,
            finished_at_ms: None,
            error: None,
            values_json: "{}".into(),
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
            cache_scope: CacheScope::Run,
            placement_site: None,
            protected: false,
            started_at_ms: None,
            secrets: BTreeMap::new(),
            path_restrictions: None,
            captured_remote: Vec::new(),
            directory_pins: Vec::new(),
            directory_roots: Vec::new(),
            used_tools: Vec::new(),
            limits: None,
            automation: origin,
            applet: None,
            session: None,
            storage_rules: Vec::new(),
            task_bucket: None,
        }
    }

    pub(super) async fn create_active(&self, spec: Spec) -> Automation {
        // A save checks that this node holds the bucket of the results.
        for stage in &spec.stages {
            if let StageKind::Run {
                output_bucket: Some(bucket),
                ..
            } = &stage.kind
            {
                let (group, owner) = (self.group, self.owner.user_id);
                seed_bucket(&self.ctx, bucket, group, owner, Vec::new()).await;
            }
        }
        let created = drive(
            CreateAutomationOperation::new(
                &self.owner,
                self.node,
                NewAutomation {
                    group_id: self.group,
                    name: "ingest".into(),
                    description: "test".into(),
                    spec,
                    workflow_id: None,
                },
            ),
            &self.ctx,
        )
        .await
        .unwrap();
        let req = ChangeAutomationOperation::new(
            &self.owner,
            (created.automation_id, Some(1)),
            AutomationChange::RequestApproval,
            self.node,
        );
        drive(req, &self.ctx).await.unwrap();
        let approve = ChangeAutomationOperation::new(
            &self.owner,
            (created.automation_id, Some(2)),
            AutomationChange::Approve,
            self.node,
        );
        drive(approve, &self.ctx).await.unwrap()
    }
}

#[tokio::test]
async fn crud_and_widening() {
    let env = Env::new().await;
    let created = drive(
        CreateAutomationOperation::new(
            &env.owner,
            env.node,
            NewAutomation {
                group_id: env.group,
                name: "qc".into(),
                description: "checks".into(),
                spec: env.base_spec(),
                workflow_id: None,
            },
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!((created.lifecycle, created.revision), (Lifecycle::Draft, 1));
    let list = drive(
        ListAutosOperation::new(&env.owner, (env.group, env.node), None, None, 10),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(list.items.len(), 1);
    let denied = drive(
        AutomationAccessOperation::new(&env.stranger, created.automation_id, env.node, Need::Read),
        &env.ctx,
    )
    .await;
    assert_eq!(denied, Err(AutomationError::NotFound));

    // Request approval, refuse non-admin writer, then approve as human admin.
    let id = created.automation_id;
    let wait = drive(
        ChangeAutomationOperation::new(
            &env.member,
            (id, Some(1)),
            AutomationChange::RequestApproval,
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(wait.lifecycle, Lifecycle::WaitingForApproval);
    assert_eq!(
        drive(
            ChangeAutomationOperation::new(
                &env.member,
                (id, Some(2)),
                AutomationChange::Approve,
                env.node
            ),
            &env.ctx,
        )
        .await,
        Err(AutomationError::Forbidden)
    );
    let active = drive(
        ChangeAutomationOperation::new(
            &env.owner,
            (id, Some(2)),
            AutomationChange::Approve,
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(active.lifecycle, Lifecycle::Active);
    assert!(active.account.is_some() && active.role_id.is_some());

    // Stale revision conflicts; narrowing applies live; widening waits in pending.
    let stale = AutomationChange::Update {
        name: Some("x".into()),
        description: None,
        spec: None,
        workflow_id: None,
    };
    assert!(matches!(
        drive(
            ChangeAutomationOperation::new(&env.owner, (id, Some(1)), stale, env.node),
            &env.ctx,
        )
        .await,
        Err(AutomationError::Conflict(_))
    ));
    let mut narrower = active.spec.clone();
    narrower.scope.limits.per_hour = Some(5);
    let narrowed = drive(
        ChangeAutomationOperation::new(
            &env.owner,
            (id, Some(active.revision)),
            AutomationChange::Update {
                name: None,
                description: None,
                spec: Some(narrower),
                workflow_id: None,
            },
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert!(narrowed.pending.is_none());
    assert_eq!(narrowed.spec.scope.limits.per_hour, Some(5));
    let mut wider = narrowed.spec.clone();
    wider.scope.limits.per_hour = Some(500);
    let staged = drive(
        ChangeAutomationOperation::new(
            &env.owner,
            (id, Some(narrowed.revision)),
            AutomationChange::Update {
                name: None,
                description: None,
                spec: Some(wider),
                workflow_id: None,
            },
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert!(staged.pending.is_some());
    let rej = drive(
        ChangeAutomationOperation::new(
            &env.owner,
            (id, Some(staged.revision)),
            AutomationChange::Reject,
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert!(rej.pending.is_none());
    let del = drive(
        ChangeAutomationOperation::new(&env.owner, (id, None), AutomationChange::Delete, env.node),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(del.lifecycle, Lifecycle::Removed);
    assert!(del.role_id.is_none());
    assert!(automation_auth(&del, env.realm).is_none());
}

#[tokio::test]
async fn paused_widening_staged() {
    let env = Env::new().await;
    let active = env.create_active(env.base_spec()).await;
    let id = active.automation_id;
    let paused = drive(
        ChangeAutomationOperation::new(
            &env.owner,
            (id, Some(active.revision)),
            AutomationChange::Pause(PauseReason::Owner),
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(paused.lifecycle, Lifecycle::Paused);
    let orig_per_hour = paused.spec.scope.limits.hour_limit();

    // Widening edit while paused keeps approved spec intact and stages in pending.
    let mut wider = paused.spec.clone();
    wider.scope.limits.per_hour = Some(orig_per_hour + 100);
    let edited = drive(
        ChangeAutomationOperation::new(
            &env.owner,
            (id, Some(paused.revision)),
            AutomationChange::Update {
                name: None,
                description: None,
                spec: Some(wider.clone()),
                workflow_id: None,
            },
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(edited.spec.scope.limits.hour_limit(), orig_per_hour);
    assert_eq!(
        edited
            .pending
            .as_ref()
            .map(|p| p.spec.scope.limits.hour_limit()),
        Some(orig_per_hour + 100)
    );

    // Resuming without approval activates only the previously approved spec.
    let resumed = drive(
        ChangeAutomationOperation::new(
            &env.owner,
            (id, Some(edited.revision)),
            AutomationChange::Resume,
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(resumed.lifecycle, Lifecycle::Active);
    assert_eq!(resumed.spec.scope.limits.hour_limit(), orig_per_hour);
    assert!(resumed.pending.is_some());

    // Pause -> RequestApproval -> Reject returns to Paused with approved spec intact.
    let paused2 = drive(
        ChangeAutomationOperation::new(
            &env.owner,
            (id, Some(resumed.revision)),
            AutomationChange::Pause(PauseReason::Owner),
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    let waiting = drive(
        ChangeAutomationOperation::new(
            &env.member,
            (id, Some(paused2.revision)),
            AutomationChange::RequestApproval,
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(waiting.lifecycle, Lifecycle::WaitingForApproval);
    assert_eq!(waiting.spec.scope.limits.hour_limit(), orig_per_hour);
    let rejected = drive(
        ChangeAutomationOperation::new(
            &env.owner,
            (id, Some(waiting.revision)),
            AutomationChange::Reject,
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(rejected.lifecycle, Lifecycle::Paused);
    assert!(rejected.pending.is_none());
    assert_eq!(rejected.spec.scope.limits.hour_limit(), orig_per_hour);
}

#[tokio::test]
async fn delete_blocked_active() {
    use super::control::CancelFiringOperation;
    use super::start::{ManualStart, StartManualOperation};

    let env = Env::new().await;
    let mut spec = env.base_spec();
    spec.scope.limits.max_active_firings = Some(1);
    let active = env.create_active(spec).await;
    let id = active.automation_id;

    let ManualStart::Started(first) = drive(
        StartManualOperation::new(&env.owner, id, env.node, "{}".into()),
        &env.ctx,
    )
    .await
    .unwrap() else {
        panic!("expected started firing");
    };
    let second = drive(
        StartManualOperation::new(&env.owner, id, env.node, "{}".into()),
        &env.ctx,
    )
    .await;
    assert!(
        matches!(second, Err(AutomationError::Limited { retry_after, .. }) if retry_after > 0),
        "{second:?}"
    );

    // Deletion is refused while an active firing exists.
    let blocked = drive(
        ChangeAutomationOperation::new(&env.owner, (id, None), AutomationChange::Delete, env.node),
        &env.ctx,
    )
    .await;
    assert!(
        matches!(blocked, Err(AutomationError::Conflict(_))),
        "{blocked:?}"
    );

    // Cancelling the firing frees the active row so deletion succeeds.
    drive(
        CancelFiringOperation::new(&env.owner, first.firing_id, (env.node, env.realm)),
        &env.ctx,
    )
    .await
    .unwrap();
    let deleted = drive(
        ChangeAutomationOperation::new(&env.owner, (id, None), AutomationChange::Delete, env.node),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(deleted.lifecycle, Lifecycle::Removed);
}

#[tokio::test]
async fn delete_without_approver() {
    // After its approver left, an automation loses its rights through the first administrator who
    // may change accounts, also when a member deletes it and after a lost cleanup.
    let env = Env::new().await;
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(env.create_active(env.base_spec()).await.automation_id);
    }
    let [service, denied] = [4_u128, 5].map(|id| UserId::local(Ulid::from(id), env.realm));
    let user = User {
        user_id: service,
        name: "robot".into(),
        subject_ids: Vec::new(),
        alias_user_ids: HashSet::new(),
        attributes: HashMap::from([(SERVICE_GROUP_ATTRIBUTE.into(), env.group.to_string())]),
    };
    let row = user.to_bytes(&env.actor()).unwrap();
    env.write_row(USER_KEYSPACE, service.to_bytes().to_vec(), row)
        .await;
    let admins = [service, denied, env.stranger.user_id];
    env.replace_admins(&admins, denied).await;
    for (id, asker) in ids.iter().zip([&env.stranger, &env.member]) {
        let change = AutomationChange::Delete;
        let delete = ChangeAutomationOperation::new(asker, (*id, None), change, env.node);
        let deleted = drive(delete, &env.ctx).await.map(|auto| auto.role_id);
        assert_eq!(deleted, Ok(None));
    }
    let user = env.member.user_id;
    let lost = WriteAutoOperation::node(ids[2], AutomationChange::Delete, user, env.realm);
    drive(lost, &env.ctx).await.unwrap();
    let upkeep = || AutoUpkeepOperation::new((env.node, env.realm), 100);
    env.replace_admins(&admins[..2], denied).await;
    assert_eq!(drive(upkeep(), &env.ctx).await.unwrap().repaired, 0);
    assert!(env.group_auth().await.roles.contains_key(&ids[2]));
    env.replace_admins(&admins, denied).await;
    assert_eq!(drive(upkeep(), &env.ctx).await.unwrap().repaired, 1);

    let auth = env.group_auth().await;
    for id in ids {
        assert!(!auth.roles.contains_key(&id));
        let account = UserId::new(id, env.realm).to_bytes();
        let row = env.read_row(USER_KEYSPACE, &account).await.unwrap();
        assert!(User::from_bytes(&row).unwrap().is_deactivated());
    }
}

#[tokio::test]
async fn resume_replaces_approver() {
    // While its approver administers the group, any writer starts an automation again. Afterwards
    // only an administrator can, who becomes the approver; others change nothing.
    let env = Env::new().await;
    let resume = |id, auth: &AuthContext| {
        ChangeAutomationOperation::new(auth, (id, None), AutomationChange::Resume, env.node)
    };
    let pause = |id| {
        let change = AutomationChange::Pause(PauseReason::Owner);
        ChangeAutomationOperation::new(&env.owner, (id, None), change, env.node)
    };
    let id = env.create_active(env.base_spec()).await.automation_id;
    drive(pause(id), &env.ctx).await.unwrap();
    let kept = drive(resume(id, &env.member), &env.ctx).await.unwrap();
    assert_eq!(kept.approved_by, Some(env.owner.user_id));
    let other = env.create_active(env.base_spec()).await.automation_id;
    for id in [id, other] {
        drive(pause(id), &env.ctx).await.unwrap();
    }

    // An approver who is deactivated counts as gone, and so does one without the admin role.
    let user = User {
        user_id: env.owner.user_id,
        name: "former".into(),
        subject_ids: Vec::new(),
        alias_user_ids: HashSet::new(),
        attributes: HashMap::from([(DEACTIVATED_ATTRIBUTE.into(), "1".into())]),
    };
    let former = env.owner.user_id.to_bytes().to_vec();
    let row = user.to_bytes(&env.actor()).unwrap();
    env.write_row(USER_KEYSPACE, former.clone(), row).await;
    let nobody = UserId::local(Ulid::from(9_u128), env.realm);
    for (id, denied) in [(id, nobody), (other, env.owner.user_id)] {
        env.replace_admins(&[env.owner.user_id, env.stranger.user_id], denied)
            .await;
        let before = env.read_row(AUTOMATIONS_KEYSPACE, &record_key(id)).await;
        let refused = drive(resume(id, &env.member), &env.ctx).await;
        assert_eq!(refused, Err(AutomationError::Forbidden));
        let after = env.read_row(AUTOMATIONS_KEYSPACE, &record_key(id)).await;
        assert_eq!(after, before, "a refused start writes nothing");

        let started = drive(resume(id, &env.stranger), &env.ctx).await.unwrap();
        assert_eq!(started.lifecycle, Lifecycle::Active);
        assert_eq!(started.approved_by, Some(env.stranger.user_id));
        assert!(!started.needs_identity_sync());
        let paths = started
            .role_paths(env.realm, env.node)
            .into_iter()
            .collect();
        assert_eq!(env.group_auth().await.roles[&id].permissions, paths);
        let mut row = user.clone();
        row.attributes.clear();
        let row = row.to_bytes(&env.actor()).unwrap();
        env.write_row(USER_KEYSPACE, former.clone(), row).await;
    }
}

// A caller without read access gets NotFound for write checks on existing and missing ids alike;
// a group reader without write access still gets Forbidden.
#[tokio::test]
async fn write_hides_missing() {
    let env = Env::new().await;
    let auto = env.create_active(env.base_spec()).await;
    let missing = Ulid::from_bytes([99; 16]);

    for id in [auto.automation_id, missing] {
        let access = AutomationAccessOperation::new(&env.stranger, id, env.node, Need::Write);
        assert_eq!(
            drive(access, &env.ctx).await,
            Err(AutomationError::NotFound)
        );
        let delete = ChangeAutomationOperation::new(
            &env.stranger,
            (id, None),
            AutomationChange::Delete,
            env.node,
        );
        assert_eq!(
            drive(delete, &env.ctx).await,
            Err(AutomationError::NotFound)
        );
    }

    let viewer = AuthContext::new(
        UserId::local(Ulid::from_bytes([4; 16]), env.realm),
        env.realm,
    );
    let mut auth = env.group_auth().await;
    let role_id = Ulid::from_bytes([46; 16]);
    let path = format!(
        "{}**",
        group_permission_path(env.realm, env.group, env.node)
    );
    auth.roles.insert(
        role_id,
        Role {
            role_id,
            name: "reader".into(),
            permissions: HashMap::from([(path, Permission::READ)]),
            assigned_users: HashSet::from([viewer.user_id]),
        },
    );
    env.write_row(
        AUTH_KEYSPACE,
        env.group.to_bytes().to_vec(),
        auth.to_bytes(&env.actor()).unwrap(),
    )
    .await;

    let read = AutomationAccessOperation::new(&viewer, auto.automation_id, env.node, Need::Read);
    assert!(drive(read, &env.ctx).await.is_ok());
    let write = AutomationAccessOperation::new(&viewer, auto.automation_id, env.node, Need::Write);
    assert_eq!(
        drive(write, &env.ctx).await,
        Err(AutomationError::Forbidden)
    );
    let absent = AutomationAccessOperation::new(&viewer, missing, env.node, Need::Write);
    assert_eq!(
        drive(absent, &env.ctx).await,
        Err(AutomationError::NotFound)
    );
}
