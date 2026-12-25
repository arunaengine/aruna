//! Authorized lifecycle transitions for an automation, checking feature switches and syncing
//! its service account.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::automation::record::{Automation, Lifecycle, Spec};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::errors::AuthorizationError;
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::structs::execution::workflow::workflow_permission_path;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::features::Feature;
use aruna_core::user::id::UserId;
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::groups::admin_check::AdminCheckOperation;
use ulid::Ulid;

use super::change::{AutomationChange, WriteAutoOperation};
use super::identity::{SyncIdentityOperation, identity_ids};
use super::tables::RefuseTablesOperation;
use super::{
    AutomationAccessOperation, AutomationError, Need, allowed, authorize_path, check_features,
};
use crate::plugins::account::{AccountError, ChooseApprover};

#[derive(Debug, PartialEq)]
enum Step {
    Access,
    Config(Box<Automation>),
    AuthWorkflow(Box<Automation>),
    Admin,
    /// Whether the approver of a paused automation stays, or the caller takes over.
    Approver(UserId),
    Tables,
    Write,
    Sync,
}

/// Checks caller rights, feature switches and human group admin for approval/rejection, writes
/// the automation change atomically, and syncs its service account and role when needed.
#[derive(Debug, PartialEq)]
pub struct ChangeAutomationOperation {
    auth: AuthContext,
    id: Ulid,
    expected: Option<u64>,
    change: AutomationChange,
    local: NodeId,
    disabled_features: BTreeSet<Feature>,
    /// The check of the buckets that a new spec, or the one to approve, writes.
    checked: Option<RefuseTablesOperation>,
    /// The change starts an automation that does not run now.
    starts: bool,
    step: Step,
}

impl ChangeAutomationOperation {
    pub fn new(
        auth: &AuthContext,
        (id, expected): (Ulid, Option<u64>),
        change: AutomationChange,
        local: NodeId,
    ) -> Self {
        Self {
            auth: auth.clone(),
            id,
            expected,
            change,
            local,
            disabled_features: BTreeSet::new(),
            checked: None,
            starts: false,
            step: Step::Access,
        }
    }

    pub fn with_disabled_features(mut self, disabled: BTreeSet<Feature>) -> Self {
        self.disabled_features = disabled;
        self
    }

    #[cfg(test)]
    pub(crate) fn expected_revision(&self) -> Option<u64> {
        self.expected
    }

    /// The spec that the change stores or approves; the others leave the automation's own.
    fn changed_spec<'a>(&'a self, auto: &'a Automation) -> Option<&'a Spec> {
        match &self.change {
            AutomationChange::Update { spec, .. } => spec.as_ref(),
            AutomationChange::Approve | AutomationChange::RequestApproval => {
                Some((auto.pending.as_ref()).map_or(&auto.spec, |pending| &pending.spec))
            }
            _ => None,
        }
    }

    fn binds_checked_revision(&self) -> bool {
        matches!(
            self.change,
            AutomationChange::Approve
                | AutomationChange::RequestApproval
                | AutomationChange::Resume
                | AutomationChange::Update { spec: None, .. }
        )
    }

    fn after_config(&mut self, auto: Automation) -> Next<Automation> {
        let owner = (auto.group_id, self.local);
        self.checked =
            (self.changed_spec(&auto)).and_then(|spec| RefuseTablesOperation::new(spec, owner));
        if self.change.edits_workflow_link() {
            let path = workflow_permission_path(self.auth.realm_id, auto.group_id);
            self.step = Step::AuthWorkflow(Box::new(auto));
            return Next::Call(authorize_path(&self.auth, &path, Permission::WRITE));
        }
        self.after_workflow_auth(&auto)
    }

    fn after_workflow_auth(&mut self, auto: &Automation) -> Next<Automation> {
        self.starts = auto.lifecycle != Lifecycle::Active;
        if self.change.needs_admin() {
            self.step = Step::Admin;
            let check = AdminCheckOperation::new(self.auth.clone(), auto.group_id);
            return Next::Call(IoCall::child(check));
        }
        if let (AutomationChange::Resume, Lifecycle::Paused, Some(approver)) =
            (&self.change, auto.lifecycle, auto.approved_by)
        {
            self.step = Step::Approver(approver);
            let account = identity_ids(auto, self.auth.realm_id).0;
            let choose = ChooseApprover::new(approver, &self.auth, (auto.group_id, account));
            return Next::Call(IoCall::child(choose));
        }
        self.check_tables()
    }

    /// Refuses a spec that writes a table bucket or has its results on another node, once the
    /// caller is authorized.
    fn check_tables(&mut self) -> Next<Automation> {
        match self.checked.take() {
            Some(check) => {
                self.step = Step::Tables;
                Next::Call(IoCall::child(check))
            }
            None => self.write_call(),
        }
    }

    fn write_call(&mut self) -> Next<Automation> {
        self.step = Step::Write;
        let write = WriteAutoOperation::new(
            (self.id, self.expected),
            self.change.clone(),
            self.auth.user_id,
            self.auth.realm_id,
        );
        Next::Call(IoCall::retry(write, &self.id.to_bytes()))
    }
}

impl Operation for ChangeAutomationOperation {
    type Output = Automation;
    type Error = AutomationError;

    fn first(&mut self) -> Result<Next<Automation>, AutomationError> {
        self.step = Step::Access;
        let access = AutomationAccessOperation::new(&self.auth, self.id, self.local, Need::Write);
        Ok(Next::Call(IoCall::child(access)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Automation>, AutomationError> {
        match std::mem::replace(&mut self.step, Step::Sync) {
            Step::Access => {
                let auto = result.child::<Automation, AutomationError>()??;
                if self.change.requires_features() {
                    self.step = Step::Config(Box::new(auto));
                    return Ok(Next::Call(IoCall::child(GetConfigOperation::new(
                        self.auth.realm_id,
                    ))));
                }
                Ok(self.after_config(auto))
            }
            Step::Config(auto) => {
                let spec = self.changed_spec(&auto).unwrap_or(&auto.spec);
                let features: &[Feature] = if spec.uses_applets() {
                    &[Feature::Automations, Feature::Applets]
                } else {
                    &[Feature::Automations]
                };
                check_features(result, &self.disabled_features, auto.group_id, features)?;
                if self.expected.is_none() && self.binds_checked_revision() {
                    self.expected = Some(auto.revision);
                } else if self
                    .expected
                    .is_some_and(|expected| expected != auto.revision)
                {
                    return Err(AutomationError::Conflict(
                        "automation changed meanwhile; read again".into(),
                    ));
                }
                Ok(self.after_config(*auto))
            }
            Step::AuthWorkflow(auto) => {
                if !allowed(result)? {
                    return Err(AutomationError::Forbidden);
                }
                Ok(self.after_workflow_auth(&auto))
            }
            Step::Admin => {
                let is_admin = result
                    .child::<bool, AuthorizationError>()?
                    .map_err(|err| AutomationError::Storage(err.to_string()))?;
                if !is_admin {
                    return Err(AutomationError::Forbidden);
                }
                Ok(self.check_tables())
            }
            Step::Approver(stored) => {
                let chosen = result.child::<Option<UserId>, AccountError>()?;
                let chosen = chosen.map_err(|error| AutomationError::Storage(error.0))?;
                if chosen.ok_or(AutomationError::Forbidden)? != stored {
                    self.change = AutomationChange::TakeOver;
                }
                Ok(self.check_tables())
            }
            Step::Tables => {
                result.child::<(), AutomationError>()??;
                Ok(self.write_call())
            }
            Step::Write => {
                let auto = result.child::<Automation, AutomationError>()??;
                let moves = self.change.moves_identity() && !auto.holds_identity();
                if moves && (auto.wants_account() || auto.account.is_some()) {
                    self.step = Step::Sync;
                    let sync = SyncIdentityOperation::new(&auto, (self.local, self.auth.realm_id));
                    return Ok(Next::Call(IoCall::child(sync.starting(self.starts))));
                }
                Ok(Next::Done(auto))
            }
            Step::Sync => Ok(Next::Done(result.child::<Automation, AutomationError>()??)),
        }
    }

    fn expected_error(error: &AutomationError) -> bool {
        error.is_expected()
    }
}
