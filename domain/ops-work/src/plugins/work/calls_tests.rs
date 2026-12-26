//! Tests the checks of a work attempt and the job reads as calls and results.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::plugins::rows::tests::{child_result, values_result};
use crate::plugins::work::tests::sample_install;
use aruna_core::install_work::WorkKind;
use aruna_core::structs::execution::job::input::PluginWorkAction;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::user::User;
use aruna_core::user::validation::{INSTALL_ATTRIBUTE, SERVICE_GROUP_ATTRIBUTE};

fn spec(install: &PluginInstall) -> PluginWorkSpec {
    PluginWorkSpec {
        realm_id: install.account.realm_id,
        install_id: install.install_id,
        work_id: Ulid::from_parts(2, 2),
        group_id: install.group_id,
        action: PluginWorkAction::Copy {
            source: "/s".into(),
            source_version: None,
            target: "/t".into(),
            version_id: Ulid::from_parts(3, 3),
        },
    }
}

fn config_of(install: &PluginInstall) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::new(install.account.realm_id, Vec::new(), 3);
    config.installs.push(install.clone());
    config
}

fn row_of(install: &PluginInstall) -> WorkRow {
    WorkRow::reserved(install, WorkKind::Copy, (Ulid::nil(), Ulid::generate()), 1)
}

fn is_child<T>(next: Next<T>) -> bool {
    matches!(next, Next::Call(IoCall::Child(_)))
}

#[test]
fn admission_reads_ordered() {
    let install = sample_install(Ulid::from_parts(1, 1));
    let mut admit = AdmitWork::new(&spec(&install), install.receiver);
    assert!(is_child(admit.first().unwrap()));
    let config = child_result(Ok::<_, GetConfigError>(config_of(&install)));
    assert!(is_child(admit.next(config).unwrap()));
    let row = child_result(Ok::<_, StoreError>(Some(row_of(&install))));
    assert!(matches!(admit.next(row), Ok(Next::Call(IoCall::Read(_)))));
    // No account row: the check of the install refuses.
    let refused = admit.next(values_result(vec![None])).unwrap_err();
    assert!(matches!(refused, WorkRefusal::Refused(_)));
}

// Work waits while the grants of its install change, and goes on once the install is active.
#[test]
fn preparing_install_waits() {
    let mut install = sample_install(Ulid::from_parts(1, 1));
    let account = User {
        user_id: install.account,
        name: "copier".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: [
            (SERVICE_GROUP_ATTRIBUTE, install.group_id),
            (INSTALL_ATTRIBUTE, install.install_id),
        ]
        .map(|(key, id)| (key.to_string(), id.to_string()))
        .into(),
    };
    let actor = Actor {
        node_id: install.receiver,
        user_id: install.account,
        realm_id: install.account.realm_id,
    };
    let row = row_of(&install);
    let mut decided = |state| {
        install.state = state;
        let admit = AdmitWork::new(&spec(&install), install.receiver);
        let user = values_result(vec![Some(account.to_bytes(&actor).unwrap().into())]);
        admit.decide(config_of(&install), row.clone(), user)
    };
    let held = decided(InstallState::Preparing).unwrap_err();
    assert!(matches!(held, WorkRefusal::Held(_)), "{held:?}");
    assert!(decided(InstallState::Active).is_ok());
}

#[test]
fn forgotten_work_ends() {
    let install = sample_install(Ulid::from_parts(1, 1));
    let mut admit = AdmitWork::new(&spec(&install), install.receiver);
    let config = child_result(Ok::<_, GetConfigError>(config_of(&install)));
    admit.next(config).unwrap();
    let gone = child_result(Ok::<Option<WorkRow>, StoreError>(None));
    let refused = admit.next(gone).unwrap_err();
    assert!(matches!(refused, WorkRefusal::Permanent(_)));
}

#[test]
fn unread_config_defers() {
    let install = sample_install(Ulid::from_parts(1, 1));
    let mut admit = AdmitWork::new(&spec(&install), install.receiver);
    let missing = child_result(Err::<RealmConfigDocument, _>(
        GetConfigError::DocumentNotFound,
    ));
    let refused = admit.next(missing).unwrap_err();
    assert!(matches!(refused, WorkRefusal::Deferred(_)));
}

#[test]
fn transfer_needs_request() {
    let install = sample_install(Ulid::from_parts(1, 1));
    let row = row_of(&install);
    let mut grants = TransferGrants::download(&install, &row, "/t");
    assert_eq!(grants.first().unwrap_err().0.kind, ErrorKind::Invalid);
}

#[test]
fn transfer_ends_patterns() {
    let install = sample_install(Ulid::from_parts(1, 1));
    let mut grants = TransferGrants::upload(&install, &row_of(&install), "/s");
    let patterns = BTreeSet::from(["/s".to_string()]);
    grants.patterns = Some(patterns.clone());
    let passed = child_result(Ok::<(), CallError>(()));
    assert_eq!(grants.next(passed), Ok(Next::Done(patterns)));
}

#[test]
fn install_job_row() {
    let install = sample_install(Ulid::from_parts(1, 1));
    let row = row_of(&install);
    let id = row.work_id.to_string();
    let mut read = JobRow::new(&install, &id);
    assert!(is_child(read.first().unwrap()));
    let found = child_result(Ok::<_, StoreError>(Some(row.clone())));
    assert_eq!(read.next(found), Ok(Next::Done(row.clone())));
    let mut earlier = row;
    earlier.account = UserId::local(Ulid::from_parts(7, 7), install.account.realm_id);
    let mut read = JobRow::new(&install, &id);
    let other = child_result(Ok::<_, StoreError>(Some(earlier)));
    assert_eq!(read.next(other).unwrap_err().0.kind, ErrorKind::NotFound);
    let mut bad = JobRow::new(&install, "x");
    assert_eq!(bad.first().unwrap_err().0.kind, ErrorKind::NotFound);
}

#[test]
fn outputs_without_summary() {
    let install = sample_install(Ulid::from_parts(1, 1));
    let place = (&install, install.receiver);
    let mut outputs = JobOutputs::new(place, "id", None);
    assert!(is_child(outputs.first().unwrap()));
    let row = child_result(Ok::<_, CallError>(row_of(&install)));
    let expected = ObjectPage {
        objects: Vec::new(),
        cursor: None,
    };
    assert_eq!(outputs.next(row), Ok(Next::Done(expected)));
    let mut bad = JobOutputs::new(place, "id", Some("x".into()));
    let row = child_result(Ok::<_, CallError>(row_of(&install)));
    assert_eq!(bad.next(row).unwrap_err().0.kind, ErrorKind::Invalid);
}
