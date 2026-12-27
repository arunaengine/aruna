//! Collects the roles and restrictions of a caller into path rules that many paths reuse.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, OnceLock};

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::errors::AuthorizationError;
use aruna_core::keyspaces::AUTH_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::permission_path::{
    bind_wildcards, compile_permission_matcher, restrictions_cover_subtree,
    validate_restriction_limits,
};
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction, Permission, Role};
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::{RealmAuthorizationDocument, RealmId};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::{GroupId, Key, KeySpace, Value};
use globset::GlobMatcher;
use ulid::Ulid;

/// A role that applies to the caller: `direct` when the caller is assigned to
/// it, `public` when the realm's Everyone principal is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollectedRole {
    pub role: Role,
    pub direct: bool,
    pub public: bool,
}

/// The caller's effective permission rules for one realm or group scope.
/// `allows` is the single authorization decision used by every read path, so a
/// caller holding many paths can decide in memory after one collection.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PermissionRules {
    inner: Arc<CompiledRules>,
}

impl PermissionRules {
    /// Compiles the role patterns once. An unusable pattern fails the whole
    /// collection so callers deny instead of silently dropping a rule.
    pub fn from_roles(
        roles: Vec<CollectedRole>,
        restrictions: Option<&[PathRestriction]>,
    ) -> Result<Self, AuthorizationError> {
        let mut rules = Vec::new();
        for CollectedRole {
            role,
            direct,
            public,
        } in roles
        {
            for (pattern, permission) in role.permissions {
                rules.push(CompiledRule {
                    matcher: compile_permission_matcher(&pattern)?,
                    permission,
                    direct,
                    public,
                });
            }
        }

        let restrictions = restrictions
            .map(|restrictions| {
                // Defense in depth: an over-limit restriction set fails the
                // collection (deny), mirroring the issuance-time rejection.
                validate_restriction_limits(restrictions)?;
                restrictions
                    .iter()
                    .map(|restriction| {
                        Ok(CompiledRestriction {
                            matcher: compile_permission_matcher(&restriction.pattern)?,
                            permission: restriction.permission.clone(),
                        })
                    })
                    .collect::<Result<Vec<_>, AuthorizationError>>()
            })
            .transpose()?;

        Ok(Self {
            inner: Arc::new(CompiledRules {
                rules,
                restrictions,
            }),
        })
    }

    /// A matching direct DENY denies outright, a public role only ever grants
    /// READ, and token path restrictions act as a whitelist on top.
    pub fn allows(&self, path: &str, required: &Permission) -> bool {
        let mut allowed = false;
        for rule in &self.inner.rules {
            if !rule.matcher.is_match(path) {
                continue;
            }
            if rule.public && rule.permission == Permission::READ && *required == Permission::READ {
                allowed = true;
            }
            if rule.direct {
                match rule.permission {
                    Permission::DENY => return false,
                    Permission::READ => {
                        if *required == Permission::READ {
                            allowed = true;
                        }
                    }
                    Permission::WRITE => allowed = true,
                }
            }
        }

        allowed && self.restrictions_allow(path, required)
    }

    /// Whether a role the caller holds directly denies `path`, whatever else would grant it.
    pub fn denies(&self, path: &str) -> bool {
        self.inner.rules.iter().any(|rule| {
            rule.direct && rule.permission == Permission::DENY && rule.matcher.is_match(path)
        })
    }

    /// Patterns of the roles the caller holds directly, for callers that derive
    /// reachable subtrees instead of deciding one concrete path.
    pub fn direct_patterns(&self) -> Vec<(String, Permission)> {
        self.inner
            .rules
            .iter()
            .filter(|rule| rule.direct)
            .map(|rule| {
                (
                    rule.matcher.glob().glob().to_string(),
                    rule.permission.clone(),
                )
            })
            .collect()
    }

    pub fn admits_scope(
        &self,
        root: &str,
        scope: &aruna_core::structs::storage::abe_access::KeyScope,
    ) -> bool {
        use aruna_core::structs::storage::abe_access::KeyScope;
        if scope.validate().is_err() {
            return false;
        }
        match scope {
            KeyScope::Exact(key) => self.allows(&format!("{root}/{key}"), &Permission::READ),
            KeyScope::Writes(writes) => (writes.iter())
                .all(|(key, _)| self.allows(&format!("{root}/{key}"), &Permission::READ)),
            KeyScope::Subtree(prefix) => self.reads_below(&format!("{root}/{prefix}")),
        }
    }

    /// Whether every path that starts with `path` is readable: a role grant and, for a scoped
    /// token, a restriction cover all of them, and no deny of either could reach one.
    pub fn reads_below(&self, path: &str) -> bool {
        (self.read_patterns()).all(|patterns| covers_below(&patterns, path))
    }

    /// Whether some path that starts with `path` may be readable, judged by the patterns: a role
    /// and, for a scoped token, a restriction may reach one, and no deny covers all of them.
    pub fn reads_some(&self, path: &str) -> bool {
        let denied = |permission: &Permission| *permission == Permission::DENY;
        (self.read_patterns()).all(|patterns| {
            (patterns.iter()).any(|(pattern, held)| !denied(held) && may_reach(pattern, path))
                && !(patterns.iter()).any(|(pattern, held)| {
                    denied(held)
                        && may_reach(pattern, path)
                        && covers_below(&[(*pattern, &Permission::READ)], path)
                })
        })
    }

    /// The patterns that decide a READ: those of the roles, then those of a scoped token.
    fn read_patterns(&self) -> impl Iterator<Item = Vec<(&str, &Permission)>> {
        let roles = (self.inner.rules.iter())
            .filter(|rule| rule.direct || rule.public && rule.permission == Permission::READ)
            .map(|rule| (rule.matcher.glob().glob(), &rule.permission))
            .collect();
        let restrictions = (self.inner.restrictions.iter()).map(|rules| {
            (rules.iter())
                .map(|rule| (rule.matcher.glob().glob(), &rule.permission))
                .collect()
        });
        std::iter::once(roles).chain(restrictions)
    }

    /// Whether some path that starts with `path` could be readable.
    fn reaches(&self, path: &str) -> bool {
        self.inner.rules.iter().any(|rule| {
            let grants = rule.direct && rule.permission != Permission::DENY
                || rule.public && rule.permission == Permission::READ;
            let pattern = rule.matcher.glob().glob();
            let fixed = pattern.split(['*', '?', '[', ']', '{', '}', '\\']).next();
            let fixed = fixed.unwrap_or_default();
            grants && (fixed.starts_with(path) || path.starts_with(fixed))
        })
    }

    /// Like [`Self::reads_below`] for `required` access: a WRITE needs WRITE grants on the whole
    /// subtree, and no deny of a role or a scoped token may reach into it.
    pub fn holds_below(&self, path: &str, required: &Permission) -> bool {
        if *required == Permission::READ {
            return self.reads_below(path);
        }
        let held = |permission: &Permission| *permission != Permission::READ;
        let patterns: Vec<_> = (self.inner.rules.iter())
            .filter(|rule| rule.direct && held(&rule.permission))
            .map(|rule| (rule.matcher.glob().glob(), &rule.permission))
            .collect();
        let restrictions = self.inner.restrictions.as_ref().map(|rules| {
            (rules.iter())
                .filter(|rule| held(&rule.permission))
                .map(|rule| (rule.matcher.glob().glob(), &rule.permission))
                .collect::<Vec<_>>()
        });
        covers_below(&patterns, path)
            && restrictions.is_none_or(|restrictions| covers_below(&restrictions, path))
    }

    fn hash_into(&self, hasher: &mut blake3::Hasher) {
        let mut add = |matcher: &GlobMatcher, permission: &Permission, flags: u8| {
            let pattern = matcher.glob().glob();
            hasher.update(&(pattern.len() as u64).to_le_bytes());
            hasher.update(pattern.as_bytes());
            let permission = match permission {
                Permission::DENY => 0,
                Permission::READ => 1,
                Permission::WRITE => 2,
            };
            hasher.update(&[permission, flags]);
        };
        for rule in &self.inner.rules {
            let flags = u8::from(rule.direct) | (u8::from(rule.public) << 1);
            add(&rule.matcher, &rule.permission, flags);
        }
        for rule in self.inner.restrictions.iter().flatten() {
            add(&rule.matcher, &rule.permission, 4);
        }
        // Restrictions that name nothing allow nothing, which no restrictions do not.
        hasher.update(&[u8::MAX, u8::from(self.inner.restrictions.is_some())]);
    }

    fn restrictions_allow(&self, path: &str, required: &Permission) -> bool {
        let Some(restrictions) = self.inner.restrictions.as_ref() else {
            return true;
        };
        if let Some(root) = path.strip_suffix("/**") {
            let patterns = restrictions
                .iter()
                .map(|restriction| (restriction.matcher.glob().glob(), &restriction.permission));
            return restrictions_cover_subtree(patterns, root, required);
        }

        let mut allowed = false;
        for restriction in restrictions {
            if !restriction.matcher.is_match(path) {
                continue;
            }
            match restriction.permission {
                Permission::DENY => return false,
                Permission::READ => {
                    if *required == Permission::READ {
                        allowed = true;
                    }
                }
                Permission::WRITE => allowed = true,
            }
        }
        allowed
    }
}

/// The caller's rules for a set of groups, collected once per request: every
/// candidate path is then decided in memory instead of driving one permission
/// check per path.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GroupPermissionRules {
    realm_id: Option<RealmId>,
    groups: HashMap<GroupId, PermissionRules>,
}

impl GroupPermissionRules {
    pub fn from_groups(
        realm_id: Option<RealmId>,
        groups: HashMap<GroupId, PermissionRules>,
    ) -> Self {
        Self { realm_id, groups }
    }

    /// Mirrors `can_read_record`: public records need no authorization, every
    /// other record is decided on its own permission path. Records outside the
    /// caller's realm stay hidden, which is stricter than a cross-realm check.
    pub fn record_visible(&self, record: &MetadataRegistryRecord) -> bool {
        record.public
            || (self.realm_id == Some(record.realm_id)
                && self.allows(record.group_id, &record.permission_path, &Permission::READ))
    }

    pub fn allows(&self, group_id: GroupId, path: &str, required: &Permission) -> bool {
        self.groups
            .get(&group_id)
            .is_some_and(|rules| rules.allows(path, required))
    }

    pub fn group_count(&self) -> usize {
        self.groups.len()
    }

    /// Whether the caller may read every path that starts with `path` in a group, or none of
    /// them; `None` when that depends on the path.
    pub fn reads_all(&self, group_id: GroupId, path: &str) -> Option<bool> {
        let Some(rules) = self.groups.get(&group_id) else {
            return Some(false);
        };
        match (rules.reads_below(path), rules.reaches(path)) {
            (true, _) => Some(true),
            (false, false) => Some(false),
            (false, true) => None,
        }
    }

    /// Adds what tells these rules apart from others, so callers with the same rules agree.
    pub fn hash_into(&self, hasher: &mut blake3::Hasher) {
        let mut groups: Vec<_> = self.groups.iter().collect();
        groups.sort_unstable_by_key(|(group_id, _)| **group_id);
        hasher.update(&(groups.len() as u64).to_le_bytes());
        for (group_id, rules) in groups {
            hasher.update(&group_id.to_bytes());
            rules.hash_into(hasher);
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct PermissionRulesConfig {
    pub auth_context: AuthContext,
    /// Selects the authorization documents to read: only the realm and the
    /// optional group segment matter, the remaining path is ignored.
    pub path: String,
}

/// Reads the realm and group authorization documents once and returns the
/// caller's rules, so bulk read paths pay O(scopes) storage reads instead of
/// one permission check per candidate path. Both documents come from one batch read.
#[derive(Debug, PartialEq)]
pub struct PermissionRulesOperation {
    config: PermissionRulesConfig,
}

impl Operation for PermissionRulesOperation {
    type Output = PermissionRules;
    type Error = AuthorizationError;

    fn first(&mut self) -> Result<Next<PermissionRules>, AuthorizationError> {
        Ok(Next::Call(IoCall::Read(rule_reads(&self.config.path)?)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<PermissionRules>, AuthorizationError> {
        let IoResult::Values(values) = result else {
            return Err(AuthorizationError::UnexpectedEvent {
                state: "PermissionRules".to_string(),
                expected: "IoResult::Values",
                got: result.label().to_string(),
            });
        };
        read_rules(&self.config.auth_context, values).map(Next::Done)
    }
}

impl PermissionRulesOperation {
    pub fn new(config: PermissionRulesConfig) -> Self {
        PermissionRulesOperation { config }
    }

    fn parse_path(path: &str) -> Result<(RealmId, Option<GroupId>), AuthorizationError> {
        let mut levels = path.split("/");
        levels.next();
        let realm = levels
            .next()
            .and_then(|rid| RealmId::from_base64(rid).ok())
            .ok_or_else(|| AuthorizationError::InvalidRealmId)?;

        let separator = levels.next();

        let group = if separator == Some("g") {
            levels.next().and_then(|g| Ulid::from_string(g).ok())
        } else {
            None
        };

        Ok((realm, group))
    }
}

/// The authorization rows a rule collection for `path` reads: the realm document, then the
/// group document when the path names a group.
pub fn rule_reads(path: &str) -> Result<Vec<(KeySpace, Key)>, AuthorizationError> {
    let (realm, group) = PermissionRulesOperation::parse_path(path)?;
    let mut reads = vec![(AUTH_KEYSPACE, Key::from(realm.as_bytes().to_vec()))];
    if let Some(group) = group {
        reads.push((AUTH_KEYSPACE, Key::from(group.to_bytes().to_vec())));
    }
    Ok(reads)
}

/// The caller's rules from the rows [`rule_reads`] named, in that order. A missing document
/// fails the collection.
pub fn read_rules(
    auth_context: &AuthContext,
    values: Vec<Option<Value>>,
) -> Result<PermissionRules, AuthorizationError> {
    let mut values = values.into_iter();
    let realm_bytes = values
        .next()
        .flatten()
        .ok_or(AuthorizationError::DocNotFound)?;
    let group_bytes = values
        .next()
        .map(|group| group.ok_or(AuthorizationError::DocNotFound))
        .transpose()?;
    let key = rules_cache_key(
        auth_context,
        realm_bytes.as_ref(),
        group_bytes.as_ref().map(AsRef::as_ref),
    );
    if let Some(inner) = rule_cache().lock().get(&key) {
        return Ok(PermissionRules { inner });
    }
    let realm = RealmAuthorizationDocument::from_bytes(&realm_bytes)?;
    let group = group_bytes
        .as_ref()
        .map(|group| {
            GroupAuthorizationDocument::from_bytes(group).map_err(AuthorizationError::from)
        })
        .transpose()?;
    let roles = collect_roles(auth_context, &realm, group.as_ref());
    let rules = PermissionRules::from_roles(roles, auth_context.path_restrictions.as_deref())?;
    rule_cache().lock().insert(key, Arc::clone(&rules.inner));
    Ok(rules)
}

#[derive(Clone, Debug)]
struct CompiledRule {
    matcher: GlobMatcher,
    permission: Permission,
    direct: bool,
    public: bool,
}

impl PartialEq for CompiledRule {
    fn eq(&self, other: &Self) -> bool {
        self.matcher.glob() == other.matcher.glob()
            && self.permission == other.permission
            && self.direct == other.direct
            && self.public == other.public
    }
}

#[derive(Clone, Debug)]
struct CompiledRestriction {
    matcher: GlobMatcher,
    permission: Permission,
}

impl PartialEq for CompiledRestriction {
    fn eq(&self, other: &Self) -> bool {
        self.matcher.glob() == other.matcher.glob() && self.permission == other.permission
    }
}

/// Compiled rules kept behind an `Arc` so cached evaluations clone in O(1).
#[derive(Clone, Debug, Default, PartialEq)]
struct CompiledRules {
    rules: Vec<CompiledRule>,
    restrictions: Option<Vec<CompiledRestriction>>,
}

/// Bounded content-addressed cache of compiled rules keyed by BLAKE3 of caller and auth rows.
const RULE_CACHE_CAPACITY: usize = 1024;

#[derive(Default)]
struct RuleCache {
    entries: HashMap<[u8; 32], Arc<CompiledRules>>,
    order: VecDeque<[u8; 32]>,
}

impl RuleCache {
    fn get(&self, key: &[u8; 32]) -> Option<Arc<CompiledRules>> {
        self.entries.get(key).cloned()
    }

    fn insert(&mut self, key: [u8; 32], rules: Arc<CompiledRules>) {
        if let Some(existing) = self.entries.get_mut(&key) {
            *existing = rules;
            return;
        }
        if self.entries.len() >= RULE_CACHE_CAPACITY
            && let Some(oldest) = self.order.pop_front()
        {
            self.entries.remove(&oldest);
        }
        self.entries.insert(key, rules);
        self.order.push_back(key);
    }
}

/// Whether `patterns` grant every path that starts with `path` and no deny could reach one. A
/// grant ends in `**` below a base of whole segments, its wildcards matched against `path`.
fn covers_below(patterns: &[(&str, &Permission)], path: &str) -> bool {
    let mut allowed = false;
    for (pattern, permission) in patterns {
        if **permission == Permission::DENY {
            let literal =
                (pattern.split(['*', '?', '[', ']', '{', '}', '\\']).next()).unwrap_or_default();
            if literal.starts_with(path) || path.starts_with(literal) {
                return false;
            }
        } else if let Some(base) = pattern.strip_suffix("**")
            && (base.is_empty() || base.ends_with('/'))
            && base_matches(base, path)
        {
            allowed = true;
        }
    }
    allowed
}

/// Whether `pattern` may match a path that starts with `path`, as far as its literal start tells.
fn may_reach(pattern: &str, path: &str) -> bool {
    let bound = bind_wildcards(pattern, path);
    let literal = (bound.split(['*', '?', '[', ']', '{', '}', '\\']).next()).unwrap_or_default();
    literal.starts_with(path) || path.starts_with(literal)
}

/// Whether the glob `base`, whole segments that end in `/`, matches as many leading segments
/// of `path`, so everything below them matches `base` followed by `**`.
fn base_matches(base: &str, path: &str) -> bool {
    let depth = base.matches('/').count();
    let Some(end) = depth.checked_sub(1) else {
        return true;
    };
    let Some((at, _)) = path.match_indices('/').nth(end) else {
        return false;
    };
    compile_permission_matcher(base).is_ok_and(|matcher| matcher.is_match(&path[..=at]))
}

fn rules_cache_key(auth_context: &AuthContext, realm: &[u8], group: Option<&[u8]>) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"aruna-permission-rules-v1\0");
    hasher.update(auth_context.user_id.realm_id.as_bytes());
    hasher.update(&auth_context.user_id.user_ulid.to_bytes());
    match auth_context.path_restrictions.as_deref() {
        None => {
            hasher.update(&[0u8]);
        }
        Some(restrictions) => {
            hasher.update(&[1u8]);
            hasher.update(&(restrictions.len() as u64).to_le_bytes());
            for restriction in restrictions {
                hasher.update(&(restriction.pattern.len() as u64).to_le_bytes());
                hasher.update(restriction.pattern.as_bytes());
                let perm = match restriction.permission {
                    Permission::READ => 1u8,
                    Permission::WRITE => 2u8,
                    Permission::DENY => 3u8,
                };
                hasher.update(&[perm]);
            }
        }
    }
    hasher.update(&(realm.len() as u64).to_le_bytes());
    hasher.update(realm);
    match group {
        None => {
            hasher.update(&[0u8]);
        }
        Some(group) => {
            hasher.update(&[1u8]);
            hasher.update(&(group.len() as u64).to_le_bytes());
            hasher.update(group);
        }
    }
    *hasher.finalize().as_bytes()
}

fn rule_cache() -> &'static Mutex<RuleCache> {
    static CACHE: OnceLock<Mutex<RuleCache>> = OnceLock::new();
    CACHE.get_or_init(Default::default)
}

fn collect_roles(
    auth_context: &AuthContext,
    realm_auth_doc: &RealmAuthorizationDocument,
    group_auth_doc: Option<&GroupAuthorizationDocument>,
) -> Vec<CollectedRole> {
    let realm_id = realm_auth_doc.realm_id;
    let auth_user = auth_context.user_id;
    let mut roles = realm_auth_doc.roles.clone();
    if let Some(group) = group_auth_doc {
        roles.extend(group.roles.clone());
    }
    roles
        .into_values()
        .filter_map(|role| {
            // Public roles apply by assigning this realm's exact Everyone
            // principal. Other nil user ids are not public for this realm.
            let public = role.is_public(realm_id);
            let direct = !auth_user.is_nil() && role.assigned_users.contains(&auth_user);
            (public || direct).then_some(CollectedRole {
                role,
                direct,
                public,
            })
        })
        .collect()
}

#[cfg(test)]
#[path = "permission_rules_tests.rs"]
mod pure_tests;
