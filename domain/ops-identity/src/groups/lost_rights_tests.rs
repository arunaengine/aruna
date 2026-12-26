//! Tests changes of rights whose author loses the right to them between the check and the write.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use aruna_core::admin_documents::{AdminDocumentOperation, AdminDocumentTarget};
use aruna_core::calls::{ChildOutcome, IoResult, Next};
use aruna_core::config_authority::AdminEventValidation;
use aruna_core::document::{
    BatchEvent, DocumentEvent, DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget,
};
use aruna_core::document_apply::ApplyError;
use aruna_core::document_apply::batch::ApplyBatchOperation;
use aruna_core::document_apply::validate::ConfigSnapshot;
use aruna_core::errors::AuthorizationError;
use aruna_core::federation::{AcceptedRealms, RegistrationMode};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{DOCUMENT_STATE_KEYSPACE, REALM_CONFIG_KEYSPACE, SYNC_OUTBOX_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::realm_vault::RealmVaultKey;
use aruna_core::reducer::{AdminDocumentState, decode_reducer_state};
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::auth::{Actor, AuthContext, NodeCapabilities, Permission, Role};
use aruna_core::structs::identity::realm::{
    OidcProviderConfig, RealmAuthorizationDocument, RealmConfigDocument, RealmNodeKind,
};
use aruna_core::structs::placement::policy::{PlacementPolicy, PlacementSelector};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::{GroupId, RoleId};
use aruna_core::user::id::UserId;
use aruna_runner::clock::stamp_time;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{read_value, task_context, write_entries, write_value};
use aruna_storage::storage::memory::MemoryStorage;
use ed25519_dalek::SigningKey;
use ulid::Ulid;
use url::Url;

use crate::document_repository::GetConfigOperation;
use crate::groups::add_member::{AddUserInput, AddUserOperation};
use crate::groups::add_role::{AddRoleConfig, AddRoleOperation};
use crate::groups::join_request::{GroupJoinInput, GroupJoinOperation, JoinAction};
use crate::groups::remove_member::{RemoveFromInput, RemoveFromOperation};
use crate::groups::remove_role::{RemoveGroupConfig, RemoveGroupOperation};
use crate::groups::set_policies::{SetGroupConfig, SetGroupOperation};
use crate::groups::update_group::{GroupChange, UpdateGroupConfig, UpdateGroupOperation};
use crate::placement::policy::create::{CreatePolicyConfig, CreatePolicyOperation};
use crate::realm::add_role::{RealmRoleConfig, RealmRoleOperation};
use crate::realm::assign_role::{AssignRolesInput, AssignRolesOperation};
use crate::realm::mutate_placement::{
    MutatePlacementConfig, MutatePlacementOperation, RealmPlacementMutation,
};
use crate::realm::node_name::{NameScope, NodeChange, NodeNameConfig, NodeNameOperation};
use crate::realm::set_admin::{SetAdminConfig, SetAdminOperation};
use crate::realm::set_compute::{SetComputeConfig, SetComputeOperation};
use crate::realm::set_email::{SetEmailConfig, SetEmailOperation};
use crate::realm::set_federation::{SetFederationConfig, SetFederationOperation};
use crate::realm::set_policies::{SetPoliciesConfig, SetPoliciesOperation};
use crate::realm::set_portal::{SetPortalConfig, SetPortalOperation};
use crate::realm::set_provider::{ProviderChange, SetProviderConfig, SetProviderOperation};
use crate::realm::set_quota::{SetQuotaConfig, SetQuotaOperation};
use crate::sync::outbox::record::new_identified_record;
use crate::users::merge::handoff::{HandoffConfig, HandoffOperation};

/// Runs `operation` as if its first call, the check, had been answered before the right was lost.
#[derive(Debug, PartialEq)]
struct CheckedBefore<O> {
    operation: O,
    answer: Option<IoResult>,
}

impl<O: Operation> Operation for CheckedBefore<O> {
    type Output = O::Output;
    type Error = O::Error;

    fn seed(&mut self, entropy: u128) {
        self.operation.seed(entropy);
    }

    fn stamp(&mut self, now_ms: u64) {
        self.operation.stamp(now_ms);
    }

    fn first(&mut self) -> Result<Next<O::Output>, O::Error> {
        let first = self.operation.first()?;
        match self.answer.take() {
            Some(answer) => self.operation.next(answer),
            None => Ok(first),
        }
    }

    fn next(&mut self, result: IoResult) -> Result<Next<O::Output>, O::Error> {
        self.operation.next(result)
    }
}

fn secret(seed: u8) -> iroh::SecretKey {
    iroh::SecretKey::from_bytes(&[seed; 32])
}

async fn copy_of(context: &DriverContext) -> Arc<DriverContext> {
    let storage = MemoryStorage::open();
    let rows = MemoryStorage::rows(&context.storage_handle).into_iter();
    let rows = rows.map(|((space, key), value)| (space, key, value));
    write_entries(&storage, rows.collect()).await;
    task_context(storage)
}

/// A realm with two management nodes and a group whose admins are the users of both.
async fn two_admins() -> (Arc<DriverContext>, Actor, Actor, GroupId, RoleId) {
    let base = task_context(MemoryStorage::open());
    let (first, group, document) = crate::tests::groups::setup_group(&base).await;
    let realm_id = first.realm_id;
    set_nodes(&base, &first, |config| {
        config.ensure_node(secret(2).public(), RealmNodeKind::Management);
    })
    .await;
    let second = Actor {
        node_id: secret(2).public(),
        user_id: UserId::local(Ulid::generate(), realm_id),
        realm_id,
    };
    let admin = (document.roles.values()).find(|role| role.name == "admin");
    let role_id = admin.expect("the admin role").role_id;
    let add = add_member(&first, group.group_id, second.user_id, role_id);
    drive(add, &base).await.unwrap();
    (base, first, second, group.group_id, role_id)
}

/// Changes the nodes in the realm config, as an applied config event does.
async fn set_nodes(
    context: &DriverContext,
    actor: &Actor,
    change: impl FnOnce(&mut RealmConfigDocument),
) {
    let config = drive(GetConfigOperation::new(actor.realm_id), context).await;
    let mut config: RealmConfigDocument = config.unwrap();
    change(&mut config);
    let bytes = config.to_bytes(actor).unwrap();
    let key = actor.realm_id.as_bytes().to_vec();
    write_value(&context.storage_handle, REALM_CONFIG_KEYSPACE, key, bytes).await;
}

fn add_member(
    actor: &Actor,
    group_id: GroupId,
    user_id: UserId,
    role_id: RoleId,
) -> AddUserOperation {
    AddUserOperation::new(AddUserInput {
        actor: actor.clone(),
        group_id,
        user_id,
        role_ids: [role_id].into(),
    })
}

fn remove_member(actor: &Actor, group_id: GroupId, user_id: UserId) -> RemoveFromOperation {
    RemoveFromOperation::new(RemoveFromInput {
        actor: actor.clone(),
        group_id,
        user_id,
        role_ids: None,
    })
}

async fn state_of(context: &DriverContext, target: &AdminDocumentTarget) -> AdminDocumentState {
    let key = reducer_state_key(target).to_vec();
    let stored = read_value(&context.storage_handle, DOCUMENT_STATE_KEYSPACE, key).await;
    decode_reducer_state(&stored.expect("the reducer state")).unwrap()
}

/// The one change `context` queued for other nodes since it was copied from `base`.
fn sent(base: &DriverContext, context: &DriverContext) -> DocumentOutboxRecord {
    let known = MemoryStorage::rows(&base.storage_handle);
    let rows = MemoryStorage::rows(&context.storage_handle).into_iter();
    let mut rows =
        rows.filter(|(row, _)| row.0 == SYNC_OUTBOX_KEYSPACE && !known.contains_key(row));
    let (_, value) = rows.next().expect("a queued change");
    assert!(rows.next().is_none(), "one change is queued");
    postcard::from_bytes(&value).unwrap()
}

async fn config_change(
    base: &DriverContext,
    actor: &Actor,
    op: AdminDocumentOperation,
) -> DocumentOutboxRecord {
    let realm_id = actor.realm_id;
    let mut state = state_of(base, &AdminDocumentTarget::RealmConfig { realm_id }).await;
    let event = state.apply_operation(actor, op, Ulid::generate()).unwrap();
    new_identified_record(
        event.event_id,
        actor.node_id,
        DocumentTarget::RealmConfig { realm_id },
        Vec::new(),
        DocumentOutboxEvent::admin(event),
        PlacementRef::NIL,
        false,
    )
}

/// The batch in which another node receives `record` of the second node.
fn batch(actor: &Actor, record: &DocumentOutboxRecord) -> ApplyBatchOperation {
    let DocumentOutboxEvent::AdminOperation { event, .. } = &record.event else {
        panic!("a change of rights is an admin operation");
    };
    let key = secret(2);
    let peer = irokle::PeerId::from_bytes(*key.public().as_bytes());
    let topic = (record.target).sync_topic_id(actor.realm_id, &record.placement);
    let origin_signature = key.sign(&event.signing_bytes(&record.placement).unwrap());
    let received = BatchEvent {
        event: DocumentEvent::AdminOperation {
            target: record.target.clone(),
            event: event.clone(),
            placement: record.placement,
            origin_signature,
        },
        actor: irokle::actor_id_for(topic, peer),
        actor_seq: 1,
        publisher_allowed: true,
    };
    ApplyBatchOperation::new(topic, actor.realm_id, vec![received], Vec::new())
}

// A received change passes its check, then its author loses the right to it here. It must not
// count any more when it is installed: a member change, a config change and a run of them.
#[tokio::test]
async fn lost_right_refused() {
    let (base, first, second, group_id, role_id) = two_admins().await;
    let remote = copy_of(&base).await;
    let third = UserId::local(Ulid::generate(), second.realm_id);
    let add = add_member(&second, group_id, third, role_id);
    drive(add, &remote).await.unwrap();
    let described = AdminDocumentOperation::ConfigDescriptionSet {
        description: "changed".to_string(),
    };
    let aborted = AdminDocumentOperation::ConfigTransitionAborted {
        transition_id: Ulid::from_parts(1, 1),
    };
    let member = sent(&base, &remote);
    let config = config_change(&base, &second, described).await;
    let run = config_change(&base, &second, aborted).await;

    let (removed, left) = (copy_of(&base).await, copy_of(&base).await);
    let removal = remove_member(&first, group_id, second.user_id);
    drive(removal, &removed).await.unwrap();
    let node_id = second.node_id.to_string();
    set_nodes(&left, &first, |config| {
        config.nodes.retain(|node| node.node_id != node_id);
    })
    .await;
    let mut counted = Vec::new();
    for (name, record, here) in [
        ("member", member, &removed),
        ("config", config, &left),
        ("config run", run, &left),
    ] {
        // While the right holds, the same batch counts, so the refusal has no other reason.
        let unchanged = copy_of(&base).await;
        let allowed = drive(batch(&first, &record), &unchanged).await.unwrap();
        let reasons = &allowed.rejections;
        assert!(reasons.is_empty(), "{name}: {reasons:?}");
        let targets = std::slice::from_ref(&record.target);
        assert_eq!(allowed.applied_targets, targets, "{name}");

        let accepted = (AdminEventValidation::Accepted, None::<Arc<ConfigSnapshot>>);
        let accepted = ChildOutcome::new(Ok::<_, ApplyError>(accepted));
        let late = CheckedBefore {
            operation: batch(&first, &record),
            answer: Some(IoResult::Child(accepted)),
        };
        let context = copy_of(here).await;
        let applied = drive(late, &context).await.unwrap();
        let DocumentOutboxEvent::AdminOperation { event, .. } = &record.event else {
            panic!("a change of rights is an admin operation");
        };
        let state = state_of(&context, &event.target).await;
        if state.applied_event_ids.contains(&event.event_id) || applied.rejections.len() != 1 {
            counted.push(name);
        }
    }
    assert_eq!(counted, Vec::<&str>::new(), "changes without a right");
}

// A pass that lost its last commit reads its events again. A revocation that is stored counts
// then too, although the node that made it has left the realm.
#[tokio::test]
async fn revocation_replays() {
    let (context, first, second, ..) = two_admins().await;
    let revoked = AdminDocumentOperation::ConfigTokenRevoked {
        token_hash: "a".repeat(64),
        expires_at: stamp_time() / 1_000 + 3_600,
        token_owner: second.user_id,
    };
    let record = config_change(&context, &second, revoked).await;
    let node_id = second.node_id.to_string();
    for pass in 1..=2 {
        let applied = drive(batch(&first, &record), &context).await;
        let applied = applied.expect("a stored revocation never fails its topic");
        let targets = std::slice::from_ref(&record.target);
        assert_eq!(applied.applied_targets, targets, "{pass}");
        set_nodes(&context, &first, |config| {
            config.nodes.retain(|node| node.node_id != node_id);
        })
        .await;
    }
}

/// Whether `operation` changes rows of a copy of `base` although its check no longer holds.
async fn late_change<O>(base: &DriverContext, operation: O) -> Option<String>
where
    O: Operation + 'static,
{
    let context = copy_of(base).await;
    let before = MemoryStorage::rows(&context.storage_handle);
    let allowed = ChildOutcome::new(Ok::<bool, AuthorizationError>(true));
    let late = CheckedBefore {
        operation,
        answer: Some(IoResult::Child(allowed)),
    };
    let result = drive(late, &context).await.map(drop);
    let outcome = format!("{result:?}");
    let changed = MemoryStorage::rows(&context.storage_handle) != before;
    let refused = !changed && outcome.starts_with("Err(Unauthorized");
    (!refused).then_some(outcome)
}

// The author of a local change loses the right to it after the check. None of the changes of
// members, roles, policies or names is written then.
#[tokio::test]
async fn late_change_refused() {
    let (base, first, second, group_id, admin) = two_admins().await;
    let realm_id = first.realm_id;
    let actor = Actor {
        user_id: UserId::local(Ulid::generate(), realm_id),
        ..first.clone()
    };
    let auth_context = AuthContext::from(&actor);
    let role = |path: &str| Role {
        role_id: Ulid::generate(),
        name: "readers".to_string(),
        permissions: HashMap::from([(format!("/{realm_id}/g/{path}"), Permission::READ)]),
        assigned_users: HashSet::new(),
    };
    let new_role = |actor: &Actor, role: Role| {
        AddRoleOperation::new(AddRoleConfig {
            auth_context: AuthContext::from(actor),
            actor: actor.clone(),
            realm_id,
            group_id,
            role,
        })
    };
    let join = |actor: &Actor, action| {
        GroupJoinOperation::new(GroupJoinInput {
            actor: actor.clone(),
            auth: AuthContext::from(actor),
            group_id,
            action,
            now_ms: 1,
        })
    };
    let readers = role(&format!("{group_id}/meta/**"));
    let role_id = readers.role_id;
    drive(new_role(&first, readers), &base).await.unwrap();
    let asking = Actor {
        user_id: UserId::local(Ulid::generate(), realm_id),
        ..first.clone()
    };
    let request = join(&asking, JoinAction::Request { message: None });
    let request = drive(request, &base).await.unwrap().request;
    let approval = JoinAction::Decide {
        request_id: request.request_id,
        approve: true,
        role_ids: [role_id].into(),
        reason: None,
    };
    let realm_admin = RealmAuthorizationDocument::default_realm_doc(realm_id);
    let realm_admin = realm_admin.roles.into_keys().collect();

    let grant = add_member(&actor, group_id, asking.user_id, admin);
    let removal = remove_member(&actor, group_id, second.user_id);
    let extra = new_role(&actor, role(&format!("{group_id}/data/**")));
    let role_removal = RemoveGroupOperation::new(RemoveGroupConfig {
        auth_context: auth_context.clone(),
        actor: actor.clone(),
        realm_id,
        group_id,
        role_id,
    });
    let policies = SetGroupOperation::new(SetGroupConfig {
        actor: actor.clone(),
        auth_context: auth_context.clone(),
        group_id,
        policies: Vec::new(),
        expected_hash: None,
    });
    let name = UpdateGroupOperation::new(UpdateGroupConfig {
        actor: actor.clone(),
        auth_context: auth_context.clone(),
        group_id,
        change: GroupChange::Name("another".to_string()),
    });
    let administrator = SetAdminOperation::new(SetAdminConfig {
        actor: actor.clone(),
        auth_context,
        user_id: second.user_id,
        admin: true,
    });
    let assignment = AssignRolesOperation::new(AssignRolesInput {
        actor: actor.clone(),
        realm_id,
        user_id: second.user_id,
        role_ids: realm_admin,
    });
    let realm_role = RealmRoleOperation::new(RealmRoleConfig {
        actor: actor.clone(),
        realm_id,
        role: role("**"),
    });
    let realm_policies = SetPoliciesOperation::new(SetPoliciesConfig {
        auth_context: AuthContext::from(&actor),
        actor: actor.clone(),
        policies: Vec::new(),
        expected_hash: None,
    });
    let late = [
        ("grant", late_change(&base, grant).await),
        ("removal", late_change(&base, removal).await),
        ("approval", late_change(&base, join(&actor, approval)).await),
        ("new role", late_change(&base, extra).await),
        ("role removal", late_change(&base, role_removal).await),
        ("policies", late_change(&base, policies).await),
        ("name", late_change(&base, name).await),
        ("administrator", late_change(&base, administrator).await),
        ("assignment", late_change(&base, assignment).await),
        ("realm role", late_change(&base, realm_role).await),
        ("realm policies", late_change(&base, realm_policies).await),
    ];
    let late = late.into_iter().filter(|(_, outcome)| outcome.is_some());
    assert_eq!(
        late.collect::<Vec<_>>(),
        Vec::new(),
        "written without a right"
    );
}

// The same for the settings of the realm: none of them changes once the author lost the right.
#[tokio::test]
async fn late_setting_refused() {
    let (base, first, second, ..) = two_admins().await;
    let actor = Actor {
        user_id: UserId::local(Ulid::generate(), first.realm_id),
        ..first.clone()
    };
    let auth_context = AuthContext::from(&actor);
    let realm_key = SigningKey::from_bytes(&[5; 32]);
    let issuer = "https://login.example.org";

    let provider = SetProviderOperation::new(SetProviderConfig {
        actor: actor.clone(),
        auth_context: auth_context.clone(),
        change: ProviderChange::Upsert(OidcProviderConfig {
            id: "another".to_string(),
            issuer: issuer.to_string(),
            audience: "client".to_string(),
            discovery_url: format!("{issuer}/.well-known/openid-configuration"),
        }),
        node_capabilities: NodeCapabilities::management_node(realm_key.clone()).unwrap(),
        now: 100,
    });
    let email = SetEmailOperation::new(SetEmailConfig {
        actor: actor.clone(),
        auth_context: auth_context.clone(),
        vault_key: RealmVaultKey::derive(&realm_key),
        profile: None,
    });
    let federation = SetFederationOperation::new(SetFederationConfig {
        actor: actor.clone(),
        auth_context: Some(auth_context.clone()),
        node_capabilities: NodeCapabilities::management_node(realm_key).unwrap(),
        name: "another".to_string(),
        description: None,
        contact: None,
        login_providers: None,
        api_url: Url::parse("https://api.example.org").unwrap(),
        portal_url: Url::parse("https://portal.example.org").unwrap(),
        registry_url: None,
        registration: RegistrationMode::Enabled,
        accepted_realms: AcceptedRealms::None,
        expected: None,
        now: 100,
    });
    let placement = MutatePlacementConfig {
        actor: actor.clone(),
        mutation: RealmPlacementMutation::SetNodeAttributes {
            node_id: first.node_id,
            location: Some("another".to_string()),
            labels: None,
        },
    };
    let placement = MutatePlacementOperation::authorized(placement, auth_context.clone());
    let selector = PlacementSelector {
        node_id: None,
        location: Some("another".to_string()),
        labels: Vec::new(),
        executor_kind: None,
    };
    let rule = PlacementPolicy::new(Ulid::generate(), "rule".to_string(), vec![selector]);
    let rule = CreatePolicyOperation::new(CreatePolicyConfig {
        actor: actor.clone(),
        auth_context: auth_context.clone(),
        policy: rule.unwrap(),
        created_at_ms: 1,
    });
    let quota = SetQuotaOperation::new(SetQuotaConfig {
        actor: actor.clone(),
        auth_context: auth_context.clone(),
        quota: Default::default(),
        replicas: Default::default(),
    });
    let portal = SetPortalOperation::new(SetPortalConfig {
        actor: actor.clone(),
        auth_context: auth_context.clone(),
        features: Some(Default::default()),
        policy: None,
        expected_revision: None,
    });
    let compute = SetComputeOperation::new(SetComputeConfig {
        actor: actor.clone(),
        auth_context: auth_context.clone(),
        compute: Default::default(),
        expected_revision: None,
    });
    let name = node_name(&actor, first.node_id, NameScope::RealmAdmin);
    let coordinator = HandoffOperation::new(HandoffConfig {
        actor,
        auth_context,
        node_id: second.node_id,
    });
    let late = [
        ("provider", late_change(&base, provider).await),
        ("email", late_change(&base, email).await),
        ("federation", late_change(&base, federation).await),
        ("placement", late_change(&base, placement).await),
        ("placement rule", late_change(&base, rule).await),
        ("quota", late_change(&base, quota).await),
        ("portal", late_change(&base, portal).await),
        ("compute", late_change(&base, compute).await),
        ("name", late_change(&base, name).await),
        ("coordinator", late_change(&base, coordinator).await),
    ];
    let late = late.into_iter().filter(|(_, outcome)| outcome.is_some());
    assert_eq!(
        late.collect::<Vec<_>>(),
        Vec::new(),
        "written without a right"
    );
}

fn node_name(actor: &Actor, node_id: NodeId, scope: NameScope) -> NodeNameOperation {
    NodeNameOperation::new(NodeNameConfig {
        actor: actor.clone(),
        auth_context: AuthContext::from(actor),
        node_id,
        change: NodeChange {
            display_name: Some(Some("another".to_string())),
            ..NodeChange::default()
        },
        scope,
    })
}

// An owner names its own device without any right to the settings, also when the name is stored.
#[tokio::test]
async fn own_device_named() {
    let (base, first, ..) = two_admins().await;
    let owner = UserId::local(Ulid::generate(), first.realm_id);
    let device = secret(3).public();
    set_nodes(&base, &first, |config| {
        config.ensure_node(device, RealmNodeKind::User { owner });
    })
    .await;
    let actor = Actor {
        user_id: owner,
        ..first
    };
    let shown = drive(node_name(&actor, device, NameScope::Owner), &base).await;
    assert_eq!(shown.unwrap().name.as_deref(), Some("another"));
}
