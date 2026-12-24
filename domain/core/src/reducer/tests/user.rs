//! Tests user document operations and how concurrent name and attribute changes merge.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;

#[test]
fn apply_operation_event() {
    let mut state = user_state();
    let actor = actor(node(1));

    let first = state
        .apply_operation(
            &actor,
            AdminDocumentOperation::UserNameSet {
                name: "Alice".to_string(),
            },
            ulid::Ulid::generate(),
        )
        .unwrap();
    let second = state
        .apply_operation(
            &actor,
            AdminDocumentOperation::UserAttributeSet {
                key: "department".to_string(),
                value: "biology".to_string(),
            },
            ulid::Ulid::generate(),
        )
        .unwrap();

    assert_eq!(first.origin_seq, 1);
    assert_eq!(first.observed.sequence_for(&actor.node_id), 0);
    assert_eq!(second.origin_seq, 2);
    assert_eq!(second.observed.sequence_for(&actor.node_id), 1);
    assert!(second.observed.observes(&first.dot()));
    assert_eq!(state.clock.sequence_for(&actor.node_id), 2);
    assert_eq!(state.materialized_user_name().as_deref(), Some("Alice"));
    assert_eq!(
        state.materialized_user_attributes().get("department"),
        Some(&"biology".to_string())
    );
}

#[test]
fn admin_document_trip() {
    let role_id = role_id(4);
    let user_id = user_id_seed(5);
    let node_id = node(6);

    assert_eq!(USER_NAME_PATH, "user.name");
    assert_eq!(DISPLAY_NAME_PATH, "group.display_name");
    assert_eq!(REALM_ID_PATH, "group.realm_id");
    assert_eq!(
        METADATA_REPLICATION_PATH,
        "realm_config.settings.metadata_replication"
    );
    assert_eq!(CONFIG_DISCOVERY_PATH, "realm_config.settings.discovery");
    assert_eq!(CONFIG_DESCRIPTION_PATH, "realm_config.description");
    assert_eq!(
        user_attribute_path("department"),
        "user.attributes.department"
    );
    assert_eq!(user_subject_path("subject-1"), "user.subject_ids.subject-1");

    let group_role = group_role_path(&role_id);
    let group_assignment = group_user_path(&role_id, &user_id);
    assert_eq!(group_role, format!("group.roles.{role_id}"));
    assert_eq!(
        group_assignment,
        format!("group.roles.{role_id}.assigned_users.{user_id}")
    );
    assert_eq!(parse_group_role(&group_role), Some(role_id));
    assert_eq!(parse_group_role(&group_assignment), None);
    assert_eq!(
        parse_group_assignment(&group_assignment),
        Some((role_id, user_id))
    );

    let realm_role = realm_role_path(&role_id);
    let realm_assignment = realm_user_path(&role_id, &user_id);
    assert_eq!(realm_role, format!("realm.roles.{role_id}"));
    assert_eq!(
        realm_assignment,
        format!("realm.roles.{role_id}.assigned_users.{user_id}")
    );
    assert_eq!(parse_realm_role(&realm_role), Some(role_id));
    assert_eq!(parse_realm_role(&realm_assignment), None);
    assert_eq!(
        parse_realm_assignment(&realm_assignment),
        Some((role_id, user_id))
    );

    let node_path = config_node_path(&node_id);
    assert_eq!(node_path, format!("realm_config.nodes.{node_id}"));
    assert_eq!(parse_config_node(&node_path), Some(node_id));
    assert_eq!(
        config_oidc_path("default"),
        "realm_config.oidc_providers.default"
    );
    assert_eq!(
        parse_config_oidc("realm_config.oidc_providers.default"),
        Some("default")
    );

    assert_eq!(parse_group_assignment("group.roles.invalid"), None);
    assert_eq!(parse_realm_assignment("realm.roles.invalid"), None);
    assert_eq!(parse_config_node("realm_config.nodes.invalid"), None);
    assert_eq!(parse_config_oidc("unknown.path"), None);
}

#[test]
fn user_disjoint_merge() {
    let mut state = user_state();

    assert_eq!(
        state.apply(&set_attr(1, 1, "orcid", "0000-0002-1825-0097")),
        Ok(AdminApplyStatus::Applied)
    );
    assert_eq!(
        state.apply(&set_attr(2, 2, "department", "biology")),
        Ok(AdminApplyStatus::Applied)
    );

    assert_eq!(
        state.materialized_user_attributes(),
        BTreeMap::from([
            ("department".to_string(), "biology".to_string()),
            ("orcid".to_string(), "0000-0002-1825-0097".to_string()),
        ])
    );
    assert!(state.conflicts.is_empty());
}

#[test]
fn invalid_user_change() {
    let mut state = user_state();
    let before = state.clone();

    assert_eq!(
        state.apply(&set_attr(1, 1, "display name", "biology")),
        Err(AdminDocumentError::InvalidUserAttribute(
            UserAttributeError::InvalidKey("display name".to_string())
        ))
    );
    assert_eq!(state, before);
}

#[test]
fn invalid_attribute_change() {
    let mut state = user_state();
    let before = state.clone();

    assert_eq!(
        state.apply(&set_attr(1, 1, "department", "bio\nmedicine")),
        Err(AdminDocumentError::InvalidUserAttribute(
            UserAttributeError::InvalidValue("department".to_string())
        ))
    );
    assert_eq!(state, before);
}

#[test]
fn same_user_recorded() {
    let mut state = user_state();

    state
        .apply(&set_attr(1, 1, "department", "physics"))
        .unwrap();
    state
        .apply(&set_attr(2, 2, "department", "biology"))
        .unwrap();

    assert!(
        !state
            .materialized_user_attributes()
            .contains_key("department")
    );
    let conflict = state
        .conflicts
        .get("user.attributes.department")
        .expect("conflict is recorded");
    assert_eq!(conflict.values.len(), 2);
    assert!(
        conflict
            .values
            .iter()
            .any(|value| value.value.as_deref() == Some("physics"))
    );
    assert!(
        conflict
            .values
            .iter()
            .any(|value| value.value.as_deref() == Some("biology"))
    );
}

#[test]
fn disjoint_subject_merge() {
    let mut state = user_state();

    state.apply(&add_subject(1, 1, "subject-1")).unwrap();
    state.apply(&add_subject(2, 2, "subject-2")).unwrap();

    assert_eq!(
        state.materialized_subject_ids(),
        BTreeSet::from(["subject-1".to_string(), "subject-2".to_string()])
    );
    assert!(state.conflicts.is_empty());
}

#[test]
fn subject_add_absent() {
    let mut state = user_state();

    state.apply(&add_subject(1, 1, "subject-1")).unwrap();
    state.apply(&remove_subject(2, 2, "subject-1")).unwrap();

    assert!(!state.materialized_subject_ids().contains("subject-1"));
    let conflict = state
        .conflicts
        .get("user.subject_ids.subject-1")
        .expect("conflict is recorded");
    assert_eq!(conflict.values.len(), 2);
    assert!(
        conflict
            .values
            .iter()
            .any(|value| value.value.as_deref() == Some("subject-1"))
    );
    assert!(conflict.values.iter().any(|value| value.value.is_none()));
}

#[test]
fn duplicate_event_idempotent() {
    let mut state = user_state();
    let event = set_attr(1, 1, "department", "biology");

    assert_eq!(state.apply(&event), Ok(AdminApplyStatus::Applied));
    let applied_once = state.clone();

    assert_eq!(state.apply(&event), Ok(AdminApplyStatus::Duplicate));
    assert_eq!(state, applied_once);
}

#[test]
fn same_origin_converge() {
    let origin = node(1);
    let newer = event(
        2,
        origin,
        2,
        AdminDocumentClock::default(),
        AdminDocumentOperation::UserAttributeSet {
            key: "department".to_string(),
            value: "biology".to_string(),
        },
    );
    let stale = event(
        1,
        origin,
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::UserAttributeSet {
            key: "orcid".to_string(),
            value: "0000-0002-1825-0097".to_string(),
        },
    );

    let mut newer_first = user_state();
    assert_eq!(newer_first.apply(&newer), Ok(AdminApplyStatus::Applied));
    assert_eq!(newer_first.apply(&stale), Ok(AdminApplyStatus::Applied));

    let mut older_first = user_state();
    older_first.apply(&stale).unwrap();
    older_first.apply(&newer).unwrap();

    assert_eq!(newer_first, older_first);
    assert_eq!(
        newer_first.materialized_user_attributes(),
        BTreeMap::from([
            ("department".to_string(), "biology".to_string()),
            ("orcid".to_string(), "0000-0002-1825-0097".to_string()),
        ])
    );
    assert_eq!(newer_first.clock.sequence_for(&origin), 2);
}

#[test]
fn same_origin_idempotent() {
    let origin = node(1);
    let older = event(
        1,
        origin,
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::UserAttributeSet {
            key: "department".to_string(),
            value: "physics".to_string(),
        },
    );
    let newer = event(
        2,
        origin,
        2,
        AdminDocumentClock::default(),
        AdminDocumentOperation::UserAttributeSet {
            key: "department".to_string(),
            value: "biology".to_string(),
        },
    );

    let mut newer_first = user_state();
    assert_eq!(newer_first.apply(&newer), Ok(AdminApplyStatus::Applied));
    let before_stale = newer_first.clone();
    assert_eq!(
        newer_first.apply(&older),
        Ok(AdminApplyStatus::StaleOriginSequence)
    );
    assert_eq!(
        newer_first.materialized_user_attributes(),
        before_stale.materialized_user_attributes()
    );
    assert!(newer_first.applied_event_ids.contains(&older.event_id));
    assert_eq!(newer_first.apply(&newer), Ok(AdminApplyStatus::Duplicate));

    let mut older_first = user_state();
    older_first.apply(&older).unwrap();
    older_first.apply(&newer).unwrap();
    assert_eq!(newer_first, older_first);
    assert_eq!(older_first.apply(&older), Ok(AdminApplyStatus::Duplicate));
    assert_eq!(
        newer_first
            .materialized_user_attributes()
            .get("department")
            .map(String::as_str),
        Some("biology")
    );
    assert!(newer_first.conflicts.is_empty());
}

#[test]
fn newer_same_order() {
    let first_origin = node(1);
    let concurrent_origin = node(2);
    let older = event(
        1,
        first_origin,
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::UserAttributeSet {
            key: "department".to_string(),
            value: "physics".to_string(),
        },
    );
    let concurrent = event(
        2,
        concurrent_origin,
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::UserAttributeSet {
            key: "department".to_string(),
            value: "chemistry".to_string(),
        },
    );
    let newer = event(
        3,
        first_origin,
        2,
        AdminDocumentClock::default(),
        AdminDocumentOperation::UserAttributeSet {
            key: "department".to_string(),
            value: "biology".to_string(),
        },
    );

    let mut conflict_first = user_state();
    conflict_first.apply(&older).unwrap();
    conflict_first.apply(&concurrent).unwrap();
    conflict_first.apply(&newer).unwrap();

    let mut newer_first = user_state();
    newer_first.apply(&older).unwrap();
    newer_first.apply(&newer).unwrap();
    newer_first.apply(&concurrent).unwrap();

    assert_eq!(conflict_first, newer_first);
    let conflict = conflict_first
        .conflicts
        .get("user.attributes.department")
        .expect("newer and concurrent values conflict");
    assert_eq!(conflict.values.len(), 2);
    assert!(conflict.values.iter().all(|value| value.dot != older.dot()));
}

#[test]
fn same_origin_stale() {
    let origin = node(1);
    let older = realm_config_event(
        1,
        origin,
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::ConfigSettingsSet {
            metadata_replication: MetadataReplicationConfig::new(3),
            discovery: RealmDiscoveryConfig::Static {
                endpoints: Vec::new(),
            },
        },
    );
    let newer_metadata = MetadataReplicationConfig::new(5);
    let newer_discovery = RealmDiscoveryConfig::Dynamic {
        methods: Vec::new(),
    };
    let newer = realm_config_event(
        2,
        origin,
        2,
        AdminDocumentClock::default(),
        AdminDocumentOperation::ConfigSettingsSet {
            metadata_replication: newer_metadata.clone(),
            discovery: newer_discovery.clone(),
        },
    );

    let mut newer_first = realm_config_state();
    newer_first.apply(&newer).unwrap();
    assert_eq!(
        newer_first.apply(&older),
        Ok(AdminApplyStatus::StaleOriginSequence)
    );

    let mut older_first = realm_config_state();
    older_first.apply(&older).unwrap();
    older_first.apply(&newer).unwrap();

    assert_eq!(newer_first, older_first);
    assert_eq!(
        newer_first.materialized_metadata_replication(),
        Some(newer_metadata)
    );
    assert_eq!(
        newer_first.materialized_realm_discovery(),
        Some(newer_discovery)
    );
    assert!(newer_first.conflicts.is_empty());
}

#[test]
fn observed_sequential_value() {
    let mut state = user_state();
    let first_origin = node(1);
    let first = event(
        1,
        first_origin,
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::UserAttributeSet {
            key: "department".to_string(),
            value: "physics".to_string(),
        },
    );
    let second = event(
        2,
        node(2),
        1,
        AdminDocumentClock::default().with_observed(first_origin, 1),
        AdminDocumentOperation::UserAttributeSet {
            key: "department".to_string(),
            value: "biology".to_string(),
        },
    );

    state.apply(&first).unwrap();
    state.apply(&second).unwrap();

    assert_eq!(
        state
            .materialized_user_attributes()
            .get("department")
            .map(String::as_str),
        Some("biology")
    );
    assert!(state.conflicts.is_empty());
}

#[test]
fn observed_name_name() {
    let mut state = user_state();
    let first_origin = node(1);
    let first = event(
        1,
        first_origin,
        1,
        AdminDocumentClock::default(),
        AdminDocumentOperation::UserNameSet {
            name: "Alice".to_string(),
        },
    );
    let second = event(
        2,
        node(2),
        1,
        AdminDocumentClock::default().with_observed(first_origin, 1),
        AdminDocumentOperation::UserNameSet {
            name: "Bob".to_string(),
        },
    );

    state.apply(&first).unwrap();
    state.apply(&second).unwrap();

    assert_eq!(state.materialized_user_name().as_deref(), Some("Bob"));
    assert!(state.conflicts.is_empty());
}

// Two changes of an account's status that did not see each other leave it switched off, by an
// administrator before its install. A later change that saw both settles it for good.
#[test]
fn contradicted_status_off() {
    let status = |origin, observed: &[u8], value: Option<&str>| {
        let key = DEACTIVATED_ATTRIBUTE.to_string();
        let clock = (observed.iter()).fold(AdminDocumentClock::default(), |clock, seen| {
            clock.with_observed(node(*seen), 1)
        });
        let operation = match value {
            Some(value) => AdminDocumentOperation::UserAttributeSet {
                key,
                value: value.to_string(),
            },
            None => AdminDocumentOperation::UserAttributeRemoved { key },
        };
        event(origin, node(origin), 1, clock, operation)
    };
    let (admin, install) = (Some("true"), Some(STOPPED_BY_INSTALL));
    for (one, other, expected) in [
        (admin, install, admin),
        (admin, None, admin),
        (install, None, install),
    ] {
        for values in [[one, other], [other, one]] {
            let mut state = user_state();
            let mut user = None;
            let mut change = |user: Option<User>, event: AdminDocumentEvent| {
                assert_eq!(state.apply(&event), Ok(AdminApplyStatus::Applied));
                materialize_user_operation(user_id(), user.as_ref(), &state, &event)
            };
            for (origin, value) in (1u8..).zip(values) {
                user = Some(change(user, status(origin, &[], value)));
            }
            let stored = |user: &User| user.attributes.get(DEACTIVATED_ATTRIBUTE).cloned();
            let mut user = user.expect("a stored account");
            assert_eq!(stored(&user).as_deref(), expected, "{values:?}");

            // An account that was stored as active before is put right with its next change.
            user.attributes.clear();
            let user = change(Some(user), set_name(3, 3, "Alice"));
            assert_eq!(stored(&user).as_deref(), expected, "{values:?}");
            let user = change(Some(user), status(4, &[1, 2], None));
            assert!(!user.is_deactivated(), "{values:?}");
            let user = change(Some(user), set_name(5, 5, "Bob"));
            assert!(!user.is_deactivated(), "settled before: {values:?}");
        }
    }
}

#[test]
fn concurrent_name_recorded() {
    let mut state = user_state();

    state.apply(&set_name(1, 1, "Alice")).unwrap();
    state.apply(&set_name(2, 2, "Bob")).unwrap();

    assert_eq!(state.materialized_user_name(), None);
    let conflict = state
        .conflicts
        .get(USER_NAME_PATH)
        .expect("conflict is recorded");
    assert_eq!(conflict.values.len(), 2);
    assert!(
        conflict
            .values
            .iter()
            .any(|value| value.value.as_deref() == Some("Alice"))
    );
    assert!(
        conflict
            .values
            .iter()
            .any(|value| value.value.as_deref() == Some("Bob"))
    );
}

#[test]
fn links_foreign_only() {
    // Only a non-nil login of another realm is linked, and never shows up as a subject.
    let mut state = user_state();
    let actor = actor(node(1));
    let realm = crate::structs::identity::realm::RealmId::from_bytes([77; 32]);
    let foreign = UserId::new(Ulid::from_bytes([5; 16]), realm);
    let added = AdminDocumentOperation::UserAliasAdded { alias: foreign };
    state
        .apply_operation(&actor, added, ulid::Ulid::generate())
        .unwrap();
    assert!(state.materialized_alias(&foreign));
    assert!(state.materialized_subject_ids().is_empty());
    let removed = AdminDocumentOperation::UserAliasRemoved { alias: foreign };
    state
        .apply_operation(&actor, removed, ulid::Ulid::generate())
        .unwrap();
    assert!(!state.materialized_alias(&foreign));
    let local = AdminDocumentOperation::UserAliasAdded {
        alias: user_id_seed(9),
    };
    assert!(
        state
            .apply_operation(&actor, local, ulid::Ulid::generate())
            .is_err()
    );
}
