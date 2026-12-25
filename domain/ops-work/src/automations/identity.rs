//! Keeps an automation's service account and role aligned with its approved scope and lifecycle.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, HashSet, VecDeque};

use aruna_core::automation::firing::Firing;
use aruna_core::automation::keys::firing_key;
use aruna_core::automation::record::{ACCOUNT_OFF, Automation, Lifecycle, PauseReason};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::AUTOMATION_RUNS_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission, Role};
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::{Key, KeySpace, RoleId, Value};
use aruna_core::user::id::UserId;
use aruna_ops_identity::groups::add_role::{AddRoleConfig, AddRoleOperation};
use aruna_ops_identity::groups::remove_role::RemoveGroupConfig;
use aruna_ops_identity::users::account_status::{AccountStatusConfig, AccountStatusOperation};
use aruna_ops_identity::users::service_account::create::{
    CreateServiceConfig, CreateServiceOperation,
};

use super::change::{AutomationChange, WriteAutoOperation};
use super::firing_reads::decode_ulid;
use super::{AutomationError, active_page};
use crate::plugins::account::{
    AccountError, AccountStanding, ReadGroupAuth, Standing, approver_actor, remove_role, step,
};

/// The permission of each path of a role.
type Paths = HashMap<String, Permission>;

/// Synchronizes an automation's service account and role using its human approver's authority. The
/// role holds the approved scope and what it still holds of the scopes of firings that go on.
#[derive(Debug, PartialEq)]
pub struct SyncIdentityOperation {
    auto: Automation,
    /// The record is in step or a pause holds the role, so rights are only taken away.
    trims: bool,
    /// A person starts the automation, which alone switches on an account that a person stopped.
    starts: bool,
    /// The paths of the role as it is stored, then as it shall be, and likewise its members.
    paths: Paths,
    members: HashSet<UserId>,
    step: Step,
    actor: Option<Actor>,
    account: UserId,
    role_id: RoleId,
    tasks: VecDeque<Task>,
    target: (Option<UserId>, Option<RoleId>),
    now_secs: u64,
}

#[derive(Debug, PartialEq)]
enum Step {
    Role,
    /// Collects the rows of the automation's firings that go on.
    Active(Vec<(KeySpace, Key)>),
    Scopes,
    /// Whether the account stays and gains no right, so the approver need not be there any more.
    Standing(bool),
    /// The role is as it shall be, so only the account is looked at.
    Settled,
    Tasks,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Task {
    /// The account was switched off by a person, so the automation stops and says why.
    Pause,
    Create,
    Activate,
    Deactivate,
    SetRole,
    RemoveRole,
    Record,
}

impl Operation for SyncIdentityOperation {
    type Output = Automation;
    type Error = AutomationError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_secs = now_ms / 1000;
    }

    fn first(&mut self) -> Result<Next<Automation>, AutomationError> {
        Ok(Next::Call(IoCall::child(ReadGroupAuth(self.auto.group_id))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Automation>, AutomationError> {
        let storage = |error: AccountError| AutomationError::Storage(error.0);
        match std::mem::replace(&mut self.step, Step::Tasks) {
            Step::Role => {
                let group = result.child::<Option<GroupAuthorizationDocument>, AccountError>()?;
                let role = (group.map_err(storage)?)
                    .and_then(|mut group| group.roles.remove(&self.role_id));
                if let Some(role) = role {
                    (self.paths, self.members) = (role.permissions, role.assigned_users);
                }
                self.step = Step::Active(Vec::new());
                return Ok(Next::Call(active_page(None)));
            }
            Step::Active(mut reads) => {
                let (rows, next) = result.page()?;
                let id = self.auto.automation_id;
                let own = (rows.iter()).filter(|(_, value)| decode_ulid(value) == Some(id));
                let firings = own.filter_map(|(key, _)| decode_ulid(key.get(1..)?));
                reads.extend(firings.map(|own| (AUTOMATION_RUNS_KEYSPACE, firing_key(id, own))));
                if next.is_some() {
                    self.step = Step::Active(reads);
                    return Ok(Next::Call(active_page(next)));
                }
                self.step = Step::Scopes;
                return Ok(Next::Call(IoCall::Read(reads)));
            }
            Step::Scopes => return self.settle(result.values()?),
            Step::Standing(narrows) => {
                let standing = result.child::<Standing, AccountError>()?;
                let standing = standing.map_err(storage)?;
                // Only the approver's own authority switches the account on again.
                if !narrows || standing.active == Some(true) {
                    self.actor = standing.actor;
                }
                self.tasks = match standing.by_hand && self.stops() {
                    true => VecDeque::from([Task::Pause]),
                    false => self.plan(standing.active),
                };
                return self.next_task();
            }
            Step::Settled => {
                let standing = result.child::<Standing, AccountError>()?;
                if standing.map_err(storage)?.by_hand {
                    self.tasks = VecDeque::from([Task::Pause]);
                }
                return self.next_task();
            }
            Step::Tasks => {}
        }
        let done = self.tasks.pop_front().ok_or(IoError::Unfinished)?;
        match done {
            Task::Record | Task::Pause => {
                self.auto = result.child::<Automation, AutomationError>()??;
            }
            _ => result.child::<(), String>()?.map_err(|reason| {
                AutomationError::Storage(format!("automation account sync failed: {reason}"))
            })?,
        }
        self.next_task()
    }

    fn expected_error(error: &AutomationError) -> bool {
        error.is_expected()
    }
}

impl SyncIdentityOperation {
    pub fn new(auto: &Automation, (node_id, realm_id): (NodeId, RealmId)) -> Self {
        let (account, role_id) = identity_ids(auto, realm_id);
        Self {
            auto: auto.clone(),
            trims: auto.wants_account() && !auto.needs_identity_sync(),
            starts: false,
            paths: Paths::new(),
            members: HashSet::new(),
            step: Step::Role,
            actor: approver_actor(auto.granter(), (node_id, realm_id)),
            account,
            role_id,
            tasks: VecDeque::new(),
            target: (None, None),
            now_secs: 0,
        }
    }

    /// Marks the sync as part of a start that a person asked for.
    pub fn starting(mut self, starts: bool) -> Self {
        self.starts = starts;
        self
    }

    /// Whether an account that a person switched off stops the automation now.
    fn stops(&self) -> bool {
        self.auto.lifecycle == Lifecycle::Active && !self.starts
    }

    /// Decides the paths of the role. A firing that goes on keeps what the role still holds of the
    /// scope it is pinned to; what is gone never comes back with it.
    fn settle(&mut self, rows: Vec<Option<Value>>) -> Result<Next<Automation>, AutomationError> {
        let (realm_id, node) = (self.account.realm_id, self.auto.host_node);
        let mut own = Paths::new();
        widen(&mut own, self.auto.role_paths(realm_id, node));
        let mut needed = own.clone();
        for row in rows.iter().flatten() {
            let firing = Firing::from_bytes(row)?;
            if !firing.state.is_terminal() {
                let paths = self.auto.role_paths_for(&firing.spec, realm_id, node);
                widen(&mut needed, paths);
            }
        }
        let stored = self.paths.clone();
        self.paths.retain(|path, held| {
            if let (Permission::WRITE, Some(needed)) = (&held, needed.get(path)) {
                *held = needed.clone();
            }
            needed.contains_key(path)
        });
        if self.trims && self.paths == stored {
            if !self.stops() {
                return Ok(Next::Done(self.auto.clone()));
            }
            self.step = Step::Settled;
            return Ok(Next::Call(self.standing(true)));
        }
        // A change that adds no right needs no approver, so any administrator of the group may
        // finish it after the approver has left.
        let covered = |(path, wanted): (&String, &Permission)| {
            (stored.get(path)).is_some_and(|held| held == wanted || *held == Permission::WRITE)
        };
        let keeps = self.auto.wants_account() && !self.trims;
        let known = self.auto.account.is_some() && self.auto.role_id.is_some();
        let assigned = self.members.contains(&self.account);
        let narrows = keeps && known && assigned && own.iter().all(covered);
        if !self.trims {
            widen(&mut self.paths, own);
            self.members = HashSet::from([self.account]);
        }
        self.step = Step::Standing(narrows);
        Ok(Next::Call(self.standing(keeps && !narrows)))
    }

    fn standing(&self, wanted: bool) -> IoCall {
        IoCall::child(AccountStanding {
            account: self.account,
            group_id: self.auto.group_id,
            approver: self.actor.clone(),
            wanted,
            asking: None,
        })
    }

    fn plan(&mut self, active: Option<bool>) -> VecDeque<Task> {
        if self.trims {
            // The record notes it, so a change made meanwhile is left behind and synced again.
            self.target = (self.auto.account, self.auto.role_id);
            return VecDeque::from([Task::SetRole, Task::Record]);
        }
        let wanted = self.auto.wants_account();
        let mut tasks = VecDeque::new();
        match (wanted, active) {
            (true, None) => tasks.push_back(Task::Create),
            (true, Some(false)) => tasks.push_back(Task::Activate),
            (false, Some(true)) => tasks.push_back(Task::Deactivate),
            _ => {}
        }
        match wanted {
            true => tasks.push_back(Task::SetRole),
            false if self.auto.role_id.is_some() => tasks.push_front(Task::RemoveRole),
            false => {}
        }
        self.target = match wanted {
            true => (Some(self.account), Some(self.role_id)),
            false => (active.map(|_| self.account), None),
        };
        if (self.auto.account, self.auto.role_id) != self.target
            || (wanted && self.auto.identity_synced_revision < self.auto.revision)
        {
            tasks.push_back(Task::Record);
        }
        tasks
    }

    fn call(&self, task: Task, actor: &Actor) -> IoCall {
        let auth = AuthContext::from(actor);
        let group_id = self.auto.group_id;
        let status = |active| {
            let status = AccountStatusOperation::new(AccountStatusConfig {
                actor: actor.clone(),
                auth_context: auth.clone(),
                target: self.account,
                active,
                now: self.now_secs,
            });
            step(status.by_install())
        };
        let write = |change| {
            let id = self.auto.automation_id;
            let write = WriteAutoOperation::node(id, change, actor.user_id, actor.realm_id);
            IoCall::retry(write, &id.to_bytes())
        };
        match task {
            Task::Pause => {
                let reason = PauseReason::Error(ACCOUNT_OFF.to_string());
                write(AutomationChange::Pause(reason))
            }
            Task::Create => step(CreateServiceOperation::new(CreateServiceConfig {
                actor: actor.clone(),
                auth_context: auth.clone(),
                group_id,
                name: format!("automation {}", self.auto.name),
                user_id: self.account,
                install: None,
            })),
            Task::Activate => status(true),
            Task::Deactivate => status(false),
            Task::SetRole => {
                let role = Role {
                    role_id: self.role_id,
                    name: format!("automation {}", self.auto.name),
                    permissions: self.paths.clone(),
                    assigned_users: self.members.clone(),
                };
                step(AddRoleOperation::new(AddRoleConfig {
                    auth_context: auth,
                    actor: actor.clone(),
                    realm_id: actor.realm_id,
                    group_id,
                    role,
                }))
            }
            Task::RemoveRole => remove_role(RemoveGroupConfig {
                auth_context: auth,
                actor: actor.clone(),
                realm_id: actor.realm_id,
                group_id,
                role_id: self.role_id,
            }),
            Task::Record => {
                let (account, role_id) = self.target;
                write(AutomationChange::Identity {
                    account,
                    role_id,
                    synced_revision: self.auto.revision,
                })
            }
        }
    }

    fn next_task(&mut self) -> Result<Next<Automation>, AutomationError> {
        let Some(task) = self.tasks.front().copied() else {
            return Ok(Next::Done(self.auto.clone()));
        };
        let actor = self.actor.clone().ok_or_else(|| {
            AutomationError::Conflict("no approver granted this automation".into())
        })?;
        Ok(Next::Call(self.call(task, &actor)))
    }
}

/// Adds `more` to `paths`: WRITE replaces what a path had, READ any denial.
fn widen(paths: &mut Paths, more: impl IntoIterator<Item = (String, Permission)>) {
    for (path, permission) in more {
        if paths.get(&path) != Some(&Permission::WRITE) {
            paths.insert(path, permission);
        }
    }
}

/// Deterministic service account and role ids derived from `auto.automation_id`.
pub fn identity_ids(auto: &Automation, realm_id: RealmId) -> (UserId, RoleId) {
    (
        UserId::new(auto.automation_id, realm_id),
        auto.automation_id,
    )
}
