//! Tests rule collection: deny precedence, bounded wildcards, restrictions and public grants.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, HashSet};

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::errors::AuthorizationError;
use aruna_core::keyspaces::AUTH_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction, Permission, Role};
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::{RealmAuthorizationDocument, RealmId};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::user::id::UserId;
use ulid::Ulid;

use super::{
    CollectedRole, PermissionRules, PermissionRulesConfig, PermissionRulesOperation, collect_roles,
};

fn role(permissions: HashMap<String, Permission>, assigned: HashSet<UserId>) -> Role {
    Role {
        role_id: Ulid::from_parts(1, 1),
        name: "test".to_string(),
        permissions,
        assigned_users: assigned,
    }
}

fn direct_rules(permissions: HashMap<String, Permission>) -> PermissionRules {
    PermissionRules::from_roles(
        vec![CollectedRole {
            role: role(permissions, HashSet::new()),
            direct: true,
            public: false,
        }],
        None,
    )
    .expect("patterns compile")
}

#[test]
fn parses_scope_path() {
    let realm_id = RealmId([4u8; 32]);
    let group_id = Ulid::from_parts(2, 2);
    let (parsed_realm, parsed_group) =
        PermissionRulesOperation::parse_path(&format!("/{realm_id}/g/{group_id}"))
            .expect("group path parses");
    assert_eq!(parsed_realm, realm_id);
    assert_eq!(parsed_group, Some(group_id));

    let (parsed_realm, parsed_group) =
        PermissionRulesOperation::parse_path(&format!("/{realm_id}/admin"))
            .expect("realm path parses");
    assert_eq!(parsed_realm, realm_id);
    assert!(parsed_group.is_none());

    assert!(PermissionRulesOperation::parse_path("/abcd/g/nope").is_err());
}

#[test]
fn deny_wins() {
    // A per-document DENY must beat the group-wide READ it overlaps.
    let realm_id = RealmId([5u8; 32]);
    let group_id = Ulid::from_parts(3, 3);
    let secret = MetadataRegistryRecord::permission_path_for(
        &realm_id,
        group_id,
        "datasets/secret",
        Ulid::from_parts(4, 4),
    );
    let sibling = MetadataRegistryRecord::permission_path_for(
        &realm_id,
        group_id,
        "datasets/open",
        Ulid::from_parts(5, 5),
    );
    let rules = direct_rules(HashMap::from([
        (
            format!("/{realm_id}/g/{group_id}/meta/**"),
            Permission::READ,
        ),
        (secret.clone(), Permission::DENY),
    ]));

    assert!(!rules.allows(&secret, &Permission::READ));
    assert!(rules.allows(&sibling, &Permission::READ));
}

#[test]
fn narrow_grant_matches() {
    // A grant on one document must not open the rest of the group.
    let realm_id = RealmId([6u8; 32]);
    let group_id = Ulid::from_parts(6, 6);
    let granted = MetadataRegistryRecord::permission_path_for(
        &realm_id,
        group_id,
        "datasets/shared",
        Ulid::from_parts(7, 7),
    );
    let other = MetadataRegistryRecord::permission_path_for(
        &realm_id,
        group_id,
        "datasets/private",
        Ulid::from_parts(8, 8),
    );
    let rules = direct_rules(HashMap::from([(granted.clone(), Permission::READ)]));

    assert!(rules.allows(&granted, &Permission::READ));
    assert!(!rules.allows(&other, &Permission::READ));
    assert!(!rules.allows(&granted, &Permission::WRITE));
}

#[test]
fn star_stays_bounded() {
    // A single-segment grant must not silently become recursive: `*` and
    // `?` never cross `/`, only `**` spans segments.
    let realm_id = RealmId([11u8; 32]);
    let group_id = Ulid::from_parts(9, 9);
    let rules = direct_rules(HashMap::from([(
        format!("/{realm_id}/g/{group_id}/*"),
        Permission::READ,
    )]));

    assert!(rules.allows(&format!("/{realm_id}/g/{group_id}/data"), &Permission::READ));
    assert!(!rules.allows(
        &format!("/{realm_id}/g/{group_id}/data/node/bucket/key"),
        &Permission::READ
    ));
}

#[test]
fn malformed_fails_collection() {
    // An uncompilable pattern denies the whole collection, never grants.
    let realm_id = RealmId([12u8; 32]);
    let group_id = Ulid::from_parts(10, 10);
    assert!(
        PermissionRules::from_roles(
            vec![CollectedRole {
                role: role(
                    HashMap::from([(format!("/{realm_id}/g/{group_id}/["), Permission::READ)]),
                    HashSet::new(),
                ),
                direct: true,
                public: false,
            }],
            None,
        )
        .is_err()
    );
}

#[test]
fn oversized_restrictions_deny() {
    let realm_id = RealmId([13u8; 32]);
    let group_id = Ulid::from_parts(11, 11);
    let pattern = format!("/{realm_id}/g/{group_id}/meta/**");
    let restrictions = vec![
        PathRestriction {
            pattern: pattern.clone(),
            permission: Permission::READ,
        };
        aruna_core::permission_path::MAX_TOKEN_RESTRICTIONS + 1
    ];
    assert!(
        PermissionRules::from_roles(
            vec![CollectedRole {
                role: role(HashMap::from([(pattern, Permission::READ)]), HashSet::new()),
                direct: true,
                public: false,
            }],
            Some(&restrictions),
        )
        .is_err()
    );
}

#[test]
fn restrictions_gate_access() {
    let realm_id = RealmId([7u8; 32]);
    let group_id = Ulid::from_parts(12, 12);
    let pattern = format!("/{realm_id}/g/{group_id}/meta/**");
    let path = format!("/{realm_id}/g/{group_id}/meta/document");
    let granted = HashMap::from([(format!("/{realm_id}/g/{group_id}/**"), Permission::WRITE)]);
    let restricted = |permission: Permission| {
        PermissionRules::from_roles(
            vec![CollectedRole {
                role: role(granted.clone(), HashSet::new()),
                direct: true,
                public: false,
            }],
            Some(&[PathRestriction {
                pattern: pattern.clone(),
                permission,
            }]),
        )
        .expect("patterns compile")
    };

    let read_only = restricted(Permission::READ);
    assert!(read_only.allows(&path, &Permission::READ));
    assert!(!read_only.allows(&path, &Permission::WRITE));
    assert!(!read_only.allows(
        &format!("/{realm_id}/g/{group_id}/data/x"),
        &Permission::READ
    ));
    assert!(!restricted(Permission::DENY).allows(&path, &Permission::READ));
}

#[test]
fn any_node_restriction() {
    let data = "/realm/g/group/data";
    let restricted = PermissionRules::from_roles(
        vec![CollectedRole {
            role: role(
                HashMap::from([(format!("{data}/**"), Permission::WRITE)]),
                HashSet::new(),
            ),
            direct: true,
            public: false,
        }],
        Some(&[PathRestriction {
            pattern: format!("{data}/*/bucket/**"),
            permission: Permission::READ,
        }]),
    )
    .expect("patterns compile");
    // Every member node grants the same scope, also for a whole subtree.
    for node in ["node-1", "node-2"] {
        assert!(restricted.allows(&format!("{data}/{node}/bucket/key"), &Permission::READ));
        assert!(restricted.allows(&format!("{data}/{node}/bucket/**"), &Permission::READ));
        assert!(!restricted.allows(&format!("{data}/{node}/other/key"), &Permission::READ));
    }
}

#[test]
fn public_grants_read() {
    // Public roles grant READ to everyone but never WRITE, and a direct
    // DENY still wins over a public grant.
    let realm_id = RealmId([8u8; 32]);
    let group_id = Ulid::from_parts(13, 13);
    let path = format!("/{realm_id}/g/{group_id}/data/object");
    let public = |permission: Permission| {
        PermissionRules::from_roles(
            vec![CollectedRole {
                role: role(
                    HashMap::from([(path.clone(), permission)]),
                    HashSet::from([UserId::nil(realm_id)]),
                ),
                direct: false,
                public: true,
            }],
            None,
        )
        .expect("patterns compile")
    };

    assert!(public(Permission::READ).allows(&path, &Permission::READ));
    assert!(!public(Permission::WRITE).allows(&path, &Permission::WRITE));
    assert!(!public(Permission::READ).allows(&path, &Permission::WRITE));

    let denied = PermissionRules::from_roles(
        vec![
            CollectedRole {
                role: role(
                    HashMap::from([(path.clone(), Permission::READ)]),
                    HashSet::from([UserId::nil(realm_id)]),
                ),
                direct: false,
                public: true,
            },
            CollectedRole {
                role: role(
                    HashMap::from([(path.clone(), Permission::DENY)]),
                    HashSet::new(),
                ),
                direct: true,
                public: false,
            },
        ],
        None,
    )
    .expect("patterns compile");
    assert!(!denied.allows(&path, &Permission::READ));
}

#[test]
fn node_glob_covers() {
    // The distributed bucket grant names every node by a wildcard segment; it covers a
    // prefix of the bucket on any node, while a deny below the prefix still hides it.
    let root = "/realm/g/group/data";
    let any_node = format!("{root}/*/bucket/**");
    let rules = direct_rules(HashMap::from([(any_node.clone(), Permission::READ)]));
    assert!(rules.reads_below(&format!("{root}/node/bucket/raw/")));
    assert!(rules.reads_below(&format!("{root}/node/bucket/raw")));
    assert!(!rules.reads_below(&format!("{root}/node/other/raw/")));
    let denied = direct_rules(HashMap::from([
        (any_node, Permission::READ),
        (format!("{root}/node/bucket/raw/x/**"), Permission::DENY),
    ]));
    assert!(!denied.reads_below(&format!("{root}/node/bucket/raw/")));
}

#[test]
fn reads_some_folder() {
    let bucket = "/realm/g/group/data/node/bucket";
    let folder = |name: &str| format!("{bucket}/{name}/");
    let deep = direct_rules(HashMap::from([(
        format!("{bucket}/results/sub/**"),
        Permission::READ,
    )]));
    assert!(deep.reads_some(&folder("results")));
    assert!(!deep.reads_some(&folder("raw")));
    let denied = direct_rules(HashMap::from([
        (format!("{bucket}/**"), Permission::READ),
        (format!("{bucket}/raw/**"), Permission::DENY),
        (format!("{bucket}/results/secret/**"), Permission::DENY),
    ]));
    assert!(!denied.reads_some(&folder("raw")));
    assert!(!denied.reads_some(&folder("raw/deep")));
    assert!(
        denied.reads_some(&folder("results")),
        "only a part is denied"
    );
    assert!(denied.reads_some(&folder("rawer")));

    // A scoped token that names any node narrows what the role grants.
    let everywhere = HashMap::from([(format!("{bucket}/**"), Permission::READ)]);
    let role = CollectedRole {
        role: role(everywhere, HashSet::new()),
        direct: true,
        public: false,
    };
    let token = PathRestriction {
        pattern: "/realm/g/group/data/*/bucket/results/**".to_string(),
        permission: Permission::READ,
    };
    let scoped = PermissionRules::from_roles(vec![role], Some(&[token])).unwrap();
    assert!(scoped.reads_some(&folder("results")));
    assert!(!scoped.reads_some(&folder("raw")));
}

#[test]
fn write_below_subtree() {
    let meta = "/realm/g/group/meta";
    let write = direct_rules(HashMap::from([(format!("{meta}/**"), Permission::WRITE)]));
    assert!(write.holds_below(&format!("{meta}/"), &Permission::WRITE));
    assert!(write.holds_below(&format!("{meta}/runs/"), &Permission::READ));
    let read = direct_rules(HashMap::from([(format!("{meta}/**"), Permission::READ)]));
    assert!(!read.holds_below(&format!("{meta}/"), &Permission::WRITE));
    assert!(read.holds_below(&format!("{meta}/"), &Permission::READ));
    let denied = direct_rules(HashMap::from([
        (format!("{meta}/**"), Permission::WRITE),
        (format!("{meta}/secret/**"), Permission::DENY),
    ]));
    assert!(!denied.holds_below(&format!("{meta}/"), &Permission::WRITE));
    assert!(denied.holds_below(&format!("{meta}/runs/"), &Permission::WRITE));
    let restricted = PermissionRules::from_roles(
        vec![CollectedRole {
            role: role(
                HashMap::from([(format!("{meta}/**"), Permission::WRITE)]),
                HashSet::new(),
            ),
            direct: true,
            public: false,
        }],
        Some(&[PathRestriction {
            pattern: format!("{meta}/**"),
            permission: Permission::READ,
        }]),
    )
    .expect("patterns compile");
    assert!(!restricted.holds_below(&format!("{meta}/"), &Permission::WRITE));
}

#[test]
fn subtree_needs_separator() {
    use aruna_core::structs::storage::abe_access::KeyScope;
    let root = "/realm/g/group/data/node/bucket";
    let narrow = format!("{root}/foo**");
    let scope = KeyScope::Subtree("foo/".into());
    let rules = direct_rules(HashMap::from([(narrow.clone(), Permission::READ)]));
    assert!(!rules.allows(&format!("{root}/foo/file"), &Permission::READ));
    assert!(!rules.admits_scope(root, &scope));
    let restricted = PermissionRules::from_roles(
        vec![CollectedRole {
            role: role(
                HashMap::from([(format!("{root}/**"), Permission::READ)]),
                HashSet::new(),
            ),
            direct: true,
            public: false,
        }],
        Some(&[PathRestriction {
            pattern: narrow,
            permission: Permission::READ,
        }]),
    )
    .expect("patterns compile");
    assert!(!restricted.allows(&format!("{root}/foo/file"), &Permission::READ));
    assert!(!restricted.admits_scope(root, &scope));
}

#[test]
fn patterns_exclude_public() {
    let realm_id = RealmId([19u8; 32]);
    let direct_path = format!("/{realm_id}/g/**");
    let public_path = format!("/{realm_id}/public/**");
    let rules = PermissionRules::from_roles(
        vec![
            CollectedRole {
                role: role(
                    HashMap::from([(direct_path.clone(), Permission::READ)]),
                    HashSet::new(),
                ),
                direct: true,
                public: false,
            },
            CollectedRole {
                role: role(
                    HashMap::from([(public_path, Permission::READ)]),
                    HashSet::from([UserId::nil(realm_id)]),
                ),
                direct: false,
                public: true,
            },
        ],
        None,
    )
    .expect("patterns compile");

    assert_eq!(
        rules.direct_patterns(),
        vec![(direct_path, Permission::READ)]
    );
}

#[test]
fn skips_foreign_nil() {
    // Only this realm's Everyone principal makes a role public.
    let realm_id = RealmId([9u8; 32]);
    let other_realm = RealmId([10u8; 32]);
    let group_id = Ulid::from_parts(14, 14);
    let foreign = role(
        HashMap::from([(
            format!("/{realm_id}/g/{group_id}/data/**"),
            Permission::READ,
        )]),
        HashSet::from([UserId::nil(other_realm)]),
    );
    let realm = RealmAuthorizationDocument {
        realm_id,
        roles: HashMap::from([(foreign.role_id, foreign)]),
        operation_restrictions: HashMap::new(),
    };

    assert!(collect_roles(&AuthContext::anonymous(realm_id), &realm, None).is_empty());
}

#[test]
fn reads_both_documents() {
    // One batch read names the realm and the group document; a missing one fails.
    let realm_id = RealmId([14u8; 32]);
    let group_id = Ulid::from(15u128);
    let config = || PermissionRulesConfig {
        auth_context: AuthContext::anonymous(realm_id),
        path: format!("/{realm_id}/g/{group_id}"),
    };
    let mut operation = PermissionRulesOperation::new(config());
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Read(reads)))
            if reads.len() == 2 && reads.iter().all(|(space, _)| *space == AUTH_KEYSPACE)
    ));
    let realm = RealmAuthorizationDocument::default_realm_doc(realm_id);
    let group =
        GroupAuthorizationDocument::default_group_doc(UserId::nil(realm_id), realm_id, group_id);
    let rows = vec![
        Some(postcard::to_allocvec(&realm).unwrap().into()),
        Some(postcard::to_allocvec(&group).unwrap().into()),
    ];
    assert!(matches!(
        operation.next(IoResult::Values(rows)),
        Ok(Next::Done(_))
    ));

    let mut failed = PermissionRulesOperation::new(config());
    failed.first().unwrap();
    let realm = Some(postcard::to_allocvec(&realm).unwrap().into());
    assert_eq!(
        failed.next(IoResult::Values(vec![realm, None])),
        Err(AuthorizationError::DocNotFound)
    );
    assert!(matches!(
        failed.next(IoResult::Done),
        Err(AuthorizationError::UnexpectedEvent { .. })
    ));
}

#[test]
fn caches_compiled_rules() {
    use std::sync::Arc;
    let realm_id = RealmId([42u8; 32]);
    let group_id = Ulid::from(42u128);
    let user_id = UserId::local(Ulid::from(99u128), realm_id);
    let realm = RealmAuthorizationDocument::default_realm_doc(realm_id);
    let group = GroupAuthorizationDocument::default_group_doc(user_id, realm_id, group_id);
    let realm_bytes: aruna_core::types::Value = postcard::to_allocvec(&realm).unwrap().into();
    let group_bytes: aruna_core::types::Value = postcard::to_allocvec(&group).unwrap().into();
    let auth = AuthContext {
        user_id,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let first = super::read_rules(
        &auth,
        vec![Some(realm_bytes.clone()), Some(group_bytes.clone())],
    )
    .expect("compiles");
    let second = super::read_rules(
        &auth,
        vec![Some(realm_bytes.clone()), Some(group_bytes.clone())],
    )
    .expect("hits cache");
    assert!(Arc::ptr_eq(&first.inner, &second.inner));

    // Changing path restrictions or group bytes misses and compiles fresh rules.
    let restricted = AuthContext {
        path_restrictions: Some(vec![PathRestriction {
            pattern: format!("/{realm_id}/g/{group_id}/meta/**"),
            permission: Permission::READ,
        }]),
        ..auth.clone()
    };
    let third = super::read_rules(
        &restricted,
        vec![Some(realm_bytes.clone()), Some(group_bytes.clone())],
    )
    .expect("compiles restricted");
    assert!(!Arc::ptr_eq(&first.inner, &third.inner));
    assert!(third.allows(
        &format!("/{realm_id}/g/{group_id}/meta/doc"),
        &Permission::READ
    ));
    assert!(!third.allows(
        &format!("/{realm_id}/g/{group_id}/data/doc"),
        &Permission::READ
    ));

    let mut updated_group = group;
    updated_group.roles.insert(
        Ulid::from(77u128),
        role(
            HashMap::from([(format!("/{realm_id}/g/{group_id}/**"), Permission::DENY)]),
            HashSet::from([user_id]),
        ),
    );
    let updated_bytes: aruna_core::types::Value =
        postcard::to_allocvec(&updated_group).unwrap().into();
    let fourth = super::read_rules(&auth, vec![Some(realm_bytes), Some(updated_bytes)])
        .expect("compiles updated group");
    assert!(!Arc::ptr_eq(&first.inner, &fourth.inner));
    assert!(!fourth.allows(
        &format!("/{realm_id}/g/{group_id}/meta/doc"),
        &Permission::READ
    ));
}
