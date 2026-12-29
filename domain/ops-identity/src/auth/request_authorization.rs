//! Authorizes REST and S3 requests: RBAC first, then policy checks.
//! Bulk routes reuse one evaluator so a group's policy state is read only once.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::check_permissions::{CheckPermissionsConfig, CheckPermissionsOperation};
use crate::auth::enforcement::{
    EnforcePolicyOperation, PolicyEvaluator, PolicyLoadOperation, group_from_path,
};
use crate::auth::error::{AuthorizeError, PolicyEnforcementError, check_error};
use crate::auth::permission_rules::{
    GroupPermissionRules, PermissionRules, PermissionRulesConfig, PermissionRulesOperation,
    read_rules, rule_reads,
};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::errors::AuthorizationError;
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::permission_path::readable_roots;
use aruna_core::request_policy::{PolicyRequest, PolicyRequestExtras, policy_request_with};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::bucket_permission_path;
use aruna_core::types::{GroupId, Key, KeySpace, Value};
use std::collections::{BTreeSet, HashMap};

type AuthorizeTurn = Result<Next<()>, AuthorizeError>;

fn check_call(auth: &AuthContext, path: &str, permission: &Permission) -> IoCall {
    IoCall::child(CheckPermissionsOperation::new(CheckPermissionsConfig {
        auth_context: auth.clone(),
        path: path.to_string(),
        required_permission: permission.clone(),
    }))
}

fn check_answer(result: IoResult) -> Result<bool, AuthorizeError> {
    result
        .child::<bool, AuthorizationError>()?
        .map_err(check_error)
}

fn enforced(result: IoResult) -> Result<(), AuthorizeError> {
    Ok(result.child::<(), PolicyEnforcementError>()??)
}

/// Authorizes one action: ordinary RBAC and public visibility first, then the
/// realm and group deny/require policies. Neither layer may grant what the
/// other denied.
#[derive(Debug, PartialEq)]
pub struct AuthorizeOperation {
    realm_id: RealmId,
    auth: AuthContext,
    path: String,
    permission: Permission,
    /// Whether a role must grant `permission`; otherwise only a role DENY refuses by role.
    grant: bool,
    /// Whether a grant on everything below `path` counts too.
    below: bool,
    request: PolicyRequest,
    tool: Option<String>,
    enforcing: bool,
}

impl AuthorizeOperation {
    pub fn new(
        realm_id: RealmId,
        auth: &AuthContext,
        path: &str,
        permission: &Permission,
        extras: PolicyRequestExtras,
    ) -> Self {
        Self {
            realm_id,
            auth: auth.clone(),
            path: path.to_string(),
            permission: permission.clone(),
            grant: true,
            below: false,
            request: policy_request_with(path, permission, Some(auth), extras),
            tool: None,
            enforcing: false,
        }
    }

    /// Judges the same compiled policies once more with `tool` as the operation name, in
    /// addition to the usual check.
    pub fn for_tool(mut self, tool: Option<String>) -> Self {
        self.tool = tool.filter(|tool| !tool.is_empty());
        self
    }

    /// With `below`, a grant on everything below `path` counts too: a role on `bucket/**` does not
    /// name the bucket itself, but its holder may list it.
    pub fn or_below(mut self, below: bool) -> Self {
        self.below = below;
        self
    }

    /// Like [`Self::new`] without the grant: only a role DENY on `path` or a request policy
    /// refuses. For a caller whose objects below `path` are authorized one by one.
    pub fn unless_denied(
        realm_id: RealmId,
        auth: &AuthContext,
        path: &str,
        permission: &Permission,
        extras: PolicyRequestExtras,
    ) -> Self {
        Self {
            grant: false,
            ..Self::new(realm_id, auth, path, permission, extras)
        }
    }
}

impl Operation for AuthorizeOperation {
    type Output = ();
    type Error = AuthorizeError;

    fn first(&mut self) -> AuthorizeTurn {
        if !self.grant {
            let reads = rule_reads(&self.path).map_err(check_error)?;
            return Ok(Next::Call(IoCall::Read(reads)));
        }
        Ok(Next::Call(check_call(
            &self.auth,
            &self.path,
            &self.permission,
        )))
    }

    fn next(&mut self, result: IoResult) -> AuthorizeTurn {
        if self.enforcing {
            match self.tool.as_deref() {
                Some(tool) => {
                    let policies = result.child::<PolicyEvaluator, PolicyEnforcementError>()??;
                    policies.evaluate(&self.request)?;
                    let tool_request = PolicyRequest {
                        operation: tool.to_string(),
                        ..self.request.clone()
                    };
                    policies.evaluate(&tool_request)?;
                }
                None => enforced(result)?,
            }
            return Ok(Next::Done(()));
        }
        let allowed = match self.grant {
            true => check_answer(result)?,
            false => {
                let values = result.values()?;
                let rules = read_rules(&self.auth, values).map_err(check_error)?;
                !rules.denies(&self.path)
            }
        };
        if !allowed {
            if !std::mem::take(&mut self.below) {
                return Err(AuthorizeError::PermissionDenied);
            }
            let below = format!("{}/", self.path);
            return Ok(Next::Call(check_call(&self.auth, &below, &self.permission)));
        }
        self.enforcing = true;
        let call = if self.tool.is_some() {
            IoCall::child(PolicyLoadOperation::for_request(
                self.realm_id,
                &self.request,
            ))
        } else {
            IoCall::child(EnforcePolicyOperation::new(
                self.realm_id,
                self.request.clone(),
            ))
        };
        Ok(Next::Call(call))
    }

    fn expected_error(error: &AuthorizeError) -> bool {
        matches!(
            error,
            AuthorizeError::PermissionDenied
                | AuthorizeError::Policy(PolicyEnforcementError::Denied { .. })
        )
    }
}

/// Authorizes `permission` by RBAC on `path` or else on `alternative`, then always enforces the
/// policies of `path`, and of `alternative` when only it granted. A policy denial is final.
/// One read holds the rules of both paths, and paths of one group share one policy load.
#[derive(Debug, PartialEq)]
pub struct AuthorizeEitherOperation {
    realm_id: RealmId,
    auth: AuthContext,
    path: String,
    alternative: String,
    permission: Permission,
    /// The rule rows of both paths, in the order of the one read.
    reads: Vec<(KeySpace, Key)>,
    stage: EitherStage,
    /// Policy requests still to enforce; the next one pops off the end.
    requests: Vec<PolicyRequest>,
}

#[derive(Debug, PartialEq)]
enum EitherStage {
    Rules,
    Policies,
}

impl AuthorizeEitherOperation {
    pub fn new(
        realm_id: RealmId,
        auth: &AuthContext,
        (path, alternative): (&str, &str),
        permission: &Permission,
    ) -> Self {
        Self {
            realm_id,
            auth: auth.clone(),
            path: path.to_string(),
            alternative: alternative.to_string(),
            permission: permission.clone(),
            reads: Vec::new(),
            stage: EitherStage::Rules,
            requests: Vec::new(),
        }
    }

    fn check(&self, path: &str) -> CheckPermissionsConfig {
        CheckPermissionsConfig {
            auth_context: self.auth.clone(),
            path: path.to_string(),
            required_permission: self.permission.clone(),
        }
    }

    /// Whether the rules of `path` allow it, decided from the rows of the one read.
    fn allowed(&self, path: &str, rows: &[Option<Value>]) -> Result<bool, AuthorizeError> {
        let check = self.check(path);
        let values = (check.reads().map_err(check_error)?.iter())
            .map(|key| {
                let index = self.reads.iter().position(|read| read == key);
                index.and_then(|index| rows.get(index).cloned().flatten())
            })
            .collect();
        check.allowed(values).map_err(check_error)
    }

    fn request(&self, path: &str) -> PolicyRequest {
        let extras = PolicyRequestExtras::rest();
        policy_request_with(path, &self.permission, Some(&self.auth), extras)
    }

    /// Loads the policies of the next request; one load serves every request of its group.
    fn enforce(&mut self) -> AuthorizeTurn {
        self.stage = EitherStage::Policies;
        Ok(match self.requests.last() {
            Some(request) => Next::Call(IoCall::child(PolicyLoadOperation::for_request(
                self.realm_id,
                request,
            ))),
            None => Next::Done(()),
        })
    }
}

impl Operation for AuthorizeEitherOperation {
    type Output = ();
    type Error = AuthorizeError;

    /// Reads the rules of `path`, and those of `alternative` it adds, at once; an alternative
    /// whose rows cannot be named fails only when its check is needed.
    fn first(&mut self) -> AuthorizeTurn {
        self.reads = self.check(&self.path).reads().map_err(check_error)?;
        for key in self.check(&self.alternative).reads().unwrap_or_default() {
            if !self.reads.contains(&key) {
                self.reads.push(key);
            }
        }
        Ok(Next::Call(IoCall::Read(self.reads.clone())))
    }

    fn next(&mut self, result: IoResult) -> AuthorizeTurn {
        match self.stage {
            EitherStage::Rules => {
                let rows = result.values()?;
                self.requests = vec![self.request(&self.path)];
                if !self.allowed(&self.path, &rows)? {
                    if !self.allowed(&self.alternative, &rows)? {
                        return Err(AuthorizeError::PermissionDenied);
                    }
                    self.requests.insert(0, self.request(&self.alternative));
                }
                self.enforce()
            }
            EitherStage::Policies => {
                let policies = result.child::<PolicyEvaluator, PolicyEnforcementError>()??;
                let group = (self.requests.last()).map(|request| group_from_path(&request.path));
                while let Some(request) =
                    (self.requests).pop_if(|request| Some(group_from_path(&request.path)) == group)
                {
                    policies.evaluate(&request)?;
                }
                self.enforce()
            }
        }
    }
}

/// Authorizes reading the metadata document at `path`: a public one needs only the request
/// policies, as every metadata read decides it, a private one also READ by role.
#[derive(Debug, PartialEq)]
pub enum AuthorizeDocumentOperation {
    Public(EnforcePolicyOperation),
    Private(AuthorizeOperation),
}

impl AuthorizeDocumentOperation {
    pub fn new(
        realm_id: RealmId,
        auth: &AuthContext,
        (path, public): (&str, bool),
        extras: PolicyRequestExtras,
    ) -> Self {
        let permission = Permission::READ;
        match public {
            true => Self::Public(EnforcePolicyOperation::new(
                realm_id,
                policy_request_with(path, &permission, Some(auth), extras),
            )),
            false => Self::Private(AuthorizeOperation::new(
                realm_id,
                auth,
                path,
                &permission,
                extras,
            )),
        }
    }
}

impl Operation for AuthorizeDocumentOperation {
    type Output = ();
    type Error = AuthorizeError;

    fn first(&mut self) -> AuthorizeTurn {
        match self {
            Self::Public(enforce) => Ok(enforce.first()?),
            Self::Private(authorize) => authorize.first(),
        }
    }

    fn next(&mut self, result: IoResult) -> AuthorizeTurn {
        match self {
            Self::Public(enforce) => Ok(enforce.next(result)?),
            Self::Private(authorize) => authorize.next(result),
        }
    }
}

/// One caller's rules and policies for a bucket, loaded once to decide many of its keys.
#[derive(Debug, PartialEq)]
pub struct BucketAccess {
    auth: AuthContext,
    bucket_path: String,
    rules: PermissionRules,
    policies: PolicyEvaluator,
}

impl BucketAccess {
    /// The access decided by rules and policies an operation has already read.
    pub fn from_parts(
        auth: AuthContext,
        bucket_path: String,
        rules: PermissionRules,
        policies: PolicyEvaluator,
    ) -> Self {
        Self {
            auth,
            bucket_path,
            rules,
            policies,
        }
    }

    /// Whether the caller holds `permission`, by role and policy, on the bucket or one key.
    pub fn allows(&self, key: Option<&str>, permission: &Permission) -> bool {
        let path = match key {
            Some(key) => format!("{}/{key}", self.bucket_path),
            None => self.bucket_path.clone(),
        };
        self.enforce(&path, permission).is_ok()
    }

    /// Enforces `permission` on `path` with the already-loaded role rules and policy sets.
    pub fn enforce(&self, path: &str, permission: &Permission) -> Result<(), AuthorizeError> {
        if !self.rules.allows(path, permission) {
            return Err(AuthorizeError::PermissionDenied);
        }
        self.judge(path, permission)
    }

    /// Enforces READ on the list of the whole bucket, which a grant on everything below it gives
    /// too, as [`AuthorizeOperation::or_below`] does.
    pub fn enforce_root(&self) -> Result<(), AuthorizeError> {
        let read = &Permission::READ;
        let below = format!("{}/", self.bucket_path);
        if !self.rules.allows(&self.bucket_path, read) && !self.rules.allows(&below, read) {
            return Err(AuthorizeError::PermissionDenied);
        }
        self.judge(&self.bucket_path, read)
    }

    /// Asks only the policies of the realm and the group.
    fn judge(&self, path: &str, permission: &Permission) -> Result<(), AuthorizeError> {
        let extras = PolicyRequestExtras::rest();
        let request = policy_request_with(path, permission, Some(&self.auth), extras);
        self.policies.evaluate(&request)?;
        Ok(())
    }

    /// Whether the caller may read every key that starts with `prefix`: READ by a grant on all
    /// of them, no role deny or path restriction below, and no policy that decides by path.
    pub fn reads_below(&self, prefix: &str) -> bool {
        let key = (!prefix.is_empty()).then_some(prefix);
        let below = format!("{}/{prefix}", self.bucket_path);
        self.allows(key, &Permission::READ)
            && self.rules.reads_below(&below)
            && !self.policies.reads_path()
    }

    /// Whether some key that starts with `prefix` may be readable; `false` only when none is.
    pub fn reads_some(&self, prefix: &str) -> bool {
        (self.rules).reads_some(&format!("{}/{prefix}", self.bucket_path))
    }
}

/// Loads one caller's [`BucketAccess`]: the rules below the bucket, then its policy sets.
#[derive(Debug, PartialEq)]
pub struct BucketAccessOperation {
    auth: AuthContext,
    realm_id: RealmId,
    group_id: GroupId,
    bucket_path: String,
    rules: Option<PermissionRules>,
}

impl BucketAccessOperation {
    pub fn new(
        auth: &AuthContext,
        (realm_id, group_id, node_id): (RealmId, GroupId, NodeId),
        bucket: &str,
    ) -> Self {
        Self {
            auth: auth.clone(),
            realm_id,
            group_id,
            bucket_path: bucket_permission_path(realm_id, group_id, node_id, bucket),
            rules: None,
        }
    }
}

impl Operation for BucketAccessOperation {
    type Output = BucketAccess;
    type Error = AuthorizeError;

    fn first(&mut self) -> Result<Next<BucketAccess>, AuthorizeError> {
        Ok(Next::Call(IoCall::child(rules_operation(
            &self.auth,
            &self.bucket_path,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<BucketAccess>, AuthorizeError> {
        let Some(rules) = self.rules.take() else {
            let rules = result
                .child::<PermissionRules, AuthorizationError>()?
                .map_err(check_error)?;
            self.rules = Some(rules);
            return Ok(Next::Call(IoCall::child(PolicyLoadOperation::new(
                self.realm_id,
                Some(self.group_id),
            ))));
        };
        let policies = result.child::<PolicyEvaluator, PolicyEnforcementError>()??;
        Ok(Next::Done(BucketAccess {
            auth: self.auth.clone(),
            bucket_path: self.bucket_path.clone(),
            rules,
            policies,
        }))
    }

    fn expected_error(error: &AuthorizeError) -> bool {
        matches!(
            error,
            AuthorizeError::PermissionDenied
                | AuthorizeError::Policy(PolicyEnforcementError::Denied { .. })
        )
    }
}

/// Collects the caller's permission rules below `root`.
pub fn rules_operation(auth_context: &AuthContext, root: &str) -> PermissionRulesOperation {
    PermissionRulesOperation::new(PermissionRulesConfig {
        auth_context: auth_context.clone(),
        path: root.to_string(),
    })
}

/// The subtrees at or below `root` the caller reaches, decided from the realm
/// and group roles together so a realm deny also applies, and narrowed by the
/// credential's own restrictions.
pub fn reachable_roots(
    rules: &PermissionRules,
    auth_context: &AuthContext,
    root: &str,
) -> Vec<String> {
    readable_roots(
        &rules.direct_patterns(),
        auth_context.path_restrictions.as_deref(),
        root,
    )
}

/// One rules collection per distinct group. Anonymous callers hold no rules, and
/// a group whose collection fails keeps none, so its records stay hidden.
#[derive(Debug, PartialEq)]
pub struct GroupRulesOperation {
    auth_context: Option<AuthContext>,
    /// Reversed, so the next group pops off the end.
    remaining: Vec<GroupId>,
    current: Option<GroupId>,
    groups: HashMap<GroupId, PermissionRules>,
}

impl GroupRulesOperation {
    pub fn new(
        auth_context: Option<&AuthContext>,
        group_ids: impl IntoIterator<Item = GroupId>,
    ) -> Self {
        let distinct: BTreeSet<_> = group_ids.into_iter().collect();
        Self {
            auth_context: auth_context.cloned(),
            remaining: distinct.into_iter().rev().collect(),
            current: None,
            groups: HashMap::new(),
        }
    }

    fn ask(&mut self) -> Next<GroupPermissionRules> {
        let Some(auth) = self.auth_context.as_ref() else {
            return Next::Done(GroupPermissionRules::default());
        };
        let Some(group_id) = self.remaining.pop() else {
            let groups = std::mem::take(&mut self.groups);
            return Next::Done(GroupPermissionRules::from_groups(
                Some(auth.realm_id),
                groups,
            ));
        };
        self.current = Some(group_id);
        let root = format!("/{}/g/{group_id}", auth.realm_id);
        Next::Call(IoCall::child(rules_operation(auth, &root)))
    }
}

impl Operation for GroupRulesOperation {
    type Output = GroupPermissionRules;
    type Error = AuthorizationError;

    fn first(&mut self) -> Result<Next<GroupPermissionRules>, AuthorizationError> {
        Ok(self.ask())
    }

    fn next(&mut self, result: IoResult) -> Result<Next<GroupPermissionRules>, AuthorizationError> {
        let rules = result.child::<PermissionRules, AuthorizationError>();
        if let (Some(group_id), Ok(Ok(rules))) = (self.current.take(), rules) {
            self.groups.insert(group_id, rules);
        }
        Ok(self.ask())
    }
}

#[cfg(test)]
#[path = "authorization_tests.rs"]
mod operation_tests;
