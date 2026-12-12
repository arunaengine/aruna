//! Tests the journal matcher: chain depth pausing on admit and upload head events.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::structs::identity::features::FeatureMode;
use aruna_core::structs::storage::blob::group_permission_path;
use aruna_core::user::id::UserId;

fn sample_auto(realm: RealmId, node: aruna_core::id::NodeId, group: GroupId) -> Automation {
    let owner = UserId::local(Ulid::from_bytes([1; 16]), realm);
    Automation {
        automation_id: Ulid::from_bytes([22; 16]),
        group_id: group,
        name: "chain".into(),
        description: String::new(),
        host_node: node,
        lifecycle: Lifecycle::Active,
        pause_reason: None,
        spec: aruna_core::automation::record::Spec::default(),
        pending: None,
        account: None,
        role_id: None,
        approved_by: Some(owner),
        approved_at_ms: Some(1),
        created_by: owner,
        created_at_ms: 1,
        updated_at_ms: 1,
        revision: 1,
        identity_synced_revision: 1,
        workflow_id: None,
    }
}

#[test]
fn admit_depth_pauses() {
    let realm = RealmId([9; 32]);
    let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let group = Ulid::from_bytes([11; 16]);
    let owner = UserId::local(Ulid::from_bytes([1; 16]), realm);
    let mut auto = sample_auto(realm, node, group);
    auto.spec.triggers.push(Trigger::DataUploaded {
        bucket: "raw".into(),
        prefix: "in/".into(),
        pattern: None,
    });
    let path = group_permission_path(realm, group, node);
    let event = SourceEvent::run_finished(
        (group, path),
        (Ulid::from_bytes([60; 16]), Ulid::from_bytes([61; 16])),
        "succeeded",
        owner,
        10,
    );
    let payload = TriggerPayload::RunFinished {
        workflow_id: Ulid::from_bytes([60; 16]),
        run_id: Ulid::from_bytes([61; 16]),
        status: RunStatus::Succeeded,
        outputs: vec![],
        applet_id: None,
        visitor: None,
        outside_input: false,
        depth: 3,
    };
    let mut operation = MatchEventsOperation::new(realm);
    operation.autos.push(auto.clone());
    operation.step = MatchStep::Admit {
        automation_index: 0,
        event: Box::new(event),
        payload: Box::new(payload),
    };
    let next = operation
        .next(IoResult::Child(ChildOutcome::new(
            Ok::<_, AutomationError>(AdmitOutcome::ChainDepth),
        )))
        .unwrap();
    assert!(matches!(next, Next::Call(IoCall::Child(_))));
    assert!(matches!(
        operation.step,
        MatchStep::PauseChain {
            automation_index: 0,
            ..
        }
    ));
    let mut paused = auto;
    paused.lifecycle = Lifecycle::Paused;
    paused.pause_reason = Some(PauseReason::ChainDepth);
    let write = operation
        .next(IoResult::Child(ChildOutcome::new(
            Ok::<_, AutomationError>(paused),
        )))
        .unwrap();
    assert_eq!(operation.report.paused, 1);
    assert_eq!(operation.report.kept, 1);
    assert!(matches!(write, Next::Call(IoCall::Write(rows)) if rows.len() == 2));
}

#[test]
fn handles_upload_head() {
    use std::collections::HashMap;

    use aruna_core::automation::firing::Firing;
    use aruna_core::errors::StorageError;
    use aruna_core::managed_copy::ManagedCopyError;
    use aruna_core::structs::storage::blob::ManagedCopyState;
    use aruna_core::structs::storage::multipart::MultipartChecksumType;

    let realm = RealmId([9; 32]);
    let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let group = Ulid::from_bytes([11; 16]);
    let owner = UserId::local(Ulid::from_bytes([1; 16]), realm);
    let mut auto = sample_auto(realm, node, group);
    auto.spec.triggers.push(Trigger::DataUploaded {
        bucket: "raw".into(),
        prefix: "in/".into(),
        pattern: None,
    });
    let version_id = Ulid::from_bytes([30; 16]);
    let event = SourceEvent::data_uploaded(
        (realm, group, node),
        ("raw", "in/file.csv"),
        version_id,
        Some(owner),
        10,
    );
    let second_version = Ulid::from_bytes([66; 16]);
    let second_event = SourceEvent::data_uploaded(
        (realm, group, node),
        ("raw", "in/second.csv"),
        second_version,
        None,
        11,
    );
    let third_version = Ulid::from_bytes([67; 16]);
    let third_event = SourceEvent::data_uploaded(
        (realm, group, node),
        ("raw", "in/third.csv"),
        third_version,
        None,
        12,
    );
    let mut config = RealmConfigDocument::default_for_realm(realm, Vec::new());
    config.features.insert(
        Feature::Automations,
        FeatureMode::Scoped {
            default: true,
            groups: Default::default(),
        },
    );
    let healthy_head = HeadObjectResult {
        location: None,
        metadata: HashMap::new(),
        source_metadata: None,
        last_refresh: None,
        version_created_at: None,
        version_id: None,
        resolved_version_id: None,
        checksum_type: MultipartChecksumType::FullObject,
        composite_hashes: HashMap::new(),
        part_count: None,
        source_policies: Vec::new(),
        source_binding: None,
    };
    let created = |id_byte: u8| {
        AdmitOutcome::Created(Firing::new(
            Ulid::from_bytes([id_byte; 16]),
            auto.automation_id,
            group,
            1,
            &auto.spec,
            TriggerPayload::Manual {
                values_json: "{}".into(),
                actor: owner,
            },
            10,
        ))
    };

    // Empty pending journal short-circuits at LastKey without reading pages or config.
    let mut empty_op = MatchEventsOperation::new(realm);
    assert!(matches!(
        empty_op.first(),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    assert_eq!(empty_op.step, MatchStep::LastKey);
    assert_eq!(
        empty_op
            .next(IoResult::Page {
                rows: Vec::new(),
                next: None,
            })
            .unwrap(),
        Next::Done(MatchReport::default())
    );

    // Transient config errors propagate before any row can be marked feature_disabled.
    let mut config_op = MatchEventsOperation::new(realm);
    config_op.first().unwrap();
    config_op
        .next(IoResult::Page {
            rows: vec![(Key::from(vec![AUTO_PENDING_ROW, 1]), Vec::new().into())],
            next: None,
        })
        .unwrap();
    config_op
        .next(IoResult::Child(ChildOutcome::new(Ok::<_, StoreError>((
            vec![(vec![AUTO_PENDING_ROW, 1], event.clone())],
            None::<Vec<u8>>,
        )))))
        .unwrap();
    let config_error = config_op.next(IoResult::Child(ChildOutcome::new(Err::<
        RealmConfigDocument,
        GetConfigError,
    >(
        GetConfigError::StorageError(StorageError::CommitFailed),
    ))));
    assert!(matches!(config_error, Err(AutomationError::Storage(_))));

    // Unavailable uploads stay pending while healthy rows proceed one bounded sweep page.
    for head_error in [
        HeadObjectError::ManagedCopyError(ManagedCopyError::NotServeable(
            ManagedCopyState::UnresolvedDeparted,
        )),
        HeadObjectError::StorageError(StorageError::CommitFailed),
    ] {
        let mut turn_one = MatchEventsOperation::new(realm);
        assert!(matches!(
            turn_one.first(),
            Ok(Next::Call(IoCall::Effect(_)))
        ));
        assert_eq!(turn_one.step, MatchStep::LastKey);
        let sweep_end = vec![AUTO_PENDING_ROW, 3];
        let read_page_one = turn_one
            .next(IoResult::Page {
                rows: vec![(Key::from(sweep_end.clone()), Vec::new().into())],
                next: None,
            })
            .unwrap();
        assert!(matches!(read_page_one, Next::Call(IoCall::Child(_))));
        assert_eq!(turn_one.step, MatchStep::Journal);
        let page_one = vec![
            (vec![AUTO_PENDING_ROW, 1], event.clone()),
            (vec![AUTO_PENDING_ROW, 2], second_event.clone()),
        ];
        let cursor_after = vec![AUTO_PENDING_ROW, 2];
        // Journal page is read before Config and Autos so new automations are never missed.
        let load_config = turn_one
            .next(IoResult::Child(ChildOutcome::new(Ok::<_, StoreError>((
                page_one,
                Some(cursor_after.clone()),
            )))))
            .unwrap();
        assert!(matches!(load_config, Next::Call(IoCall::Child(_))));
        assert_eq!(turn_one.step, MatchStep::Config);
        let load_autos = turn_one
            .next(IoResult::Child(ChildOutcome::new(Ok::<_, GetConfigError>(
                config.clone(),
            ))))
            .unwrap();
        assert!(matches!(load_autos, Next::Call(IoCall::Page { .. })));
        assert_eq!(turn_one.step, MatchStep::Autos);
        let seen_first = turn_one
            .next(IoResult::Page {
                rows: vec![(
                    aruna_core::automation::keys::record_key(auto.automation_id),
                    auto.to_bytes().unwrap().into(),
                )],
                next: None,
            })
            .unwrap();
        assert!(matches!(seen_first, Next::Call(IoCall::Read(_))));
        let head_first = turn_one.next(IoResult::Values(vec![None])).unwrap();
        assert!(matches!(head_first, Next::Call(IoCall::Child(_))));

        // Non-definitive HEAD error retains row 1 and moves directly to row 2 (no Delete).
        let seen_second = turn_one
            .next(IoResult::Child(ChildOutcome::new(Err::<
                HeadObjectResult,
                HeadObjectError,
            >(head_error))))
            .unwrap();
        assert_eq!(turn_one.report.deferred, 1);
        assert!(matches!(seen_second, Next::Call(IoCall::Read(_))));

        let head_second = turn_one.next(IoResult::Values(vec![None])).unwrap();
        assert!(matches!(head_second, Next::Call(IoCall::Child(_))));
        assert!(
            matches!(turn_one.step, MatchStep::EnrichUpload { ref key, .. } if key == "in/second.csv")
        );
        let admit_second = turn_one
            .next(IoResult::Child(ChildOutcome::new(
                Ok::<_, HeadObjectError>(healthy_head.clone()),
            )))
            .unwrap();
        assert!(matches!(admit_second, Next::Call(IoCall::Child(_))));
        let drop_second = turn_one
            .next(IoResult::Child(ChildOutcome::new(
                Ok::<_, AutomationError>(created(81)),
            )))
            .unwrap();
        assert!(matches!(
            drop_second,
            Next::Call(IoCall::Delete(ref keys)) if keys[0].1.as_ref() == [AUTO_PENDING_ROW, 2]
        ));

        // Turn 1 yields the bounded cursor so timers and firings run before page 2.
        let expected_cursor = MatchCursor {
            after: cursor_after,
            end_key: sweep_end,
        };
        let turn_one_done = turn_one.next(IoResult::Done).unwrap();
        assert_eq!(
            turn_one_done,
            Next::Done(MatchReport {
                scanned: 2,
                fired: 1,
                skipped: 0,
                kept: 0,
                paused: 0,
                deferred: 1,
                next_cursor: Some(expected_cursor.clone()),
            })
        );

        // Turn 2 wraps once reaching end_key even if newer rows arrived after sweep start.
        let mut late_auto = sample_auto(realm, node, group);
        late_auto.automation_id = Ulid::from_bytes([23; 16]);
        late_auto.spec.triggers.push(Trigger::DataUploaded {
            bucket: "raw".into(),
            prefix: "in/third".into(),
            pattern: None,
        });
        let mut turn_two = MatchEventsOperation::new(realm).with_cursor(Some(expected_cursor));
        assert!(matches!(turn_two.first(), Ok(Next::Call(IoCall::Child(_)))));
        assert_eq!(turn_two.step, MatchStep::Journal);
        let page_two = vec![(vec![AUTO_PENDING_ROW, 3], third_event.clone())];
        turn_two
            .next(IoResult::Child(ChildOutcome::new(Ok::<_, StoreError>((
                page_two,
                Some(vec![AUTO_PENDING_ROW, 4]),
            )))))
            .unwrap();
        turn_two
            .next(IoResult::Child(ChildOutcome::new(Ok::<_, GetConfigError>(
                config.clone(),
            ))))
            .unwrap();
        let seen_third = turn_two
            .next(IoResult::Page {
                rows: vec![(
                    aruna_core::automation::keys::record_key(late_auto.automation_id),
                    late_auto.to_bytes().unwrap().into(),
                )],
                next: None,
            })
            .unwrap();
        assert!(matches!(seen_third, Next::Call(IoCall::Read(_))));
        let head_third = turn_two.next(IoResult::Values(vec![None])).unwrap();
        assert!(matches!(head_third, Next::Call(IoCall::Child(_))));
        assert!(
            matches!(turn_two.step, MatchStep::EnrichUpload { ref key, .. } if key == "in/third.csv")
        );
        let admit_third = turn_two
            .next(IoResult::Child(ChildOutcome::new(
                Ok::<_, HeadObjectError>(healthy_head.clone()),
            )))
            .unwrap();
        assert!(matches!(admit_third, Next::Call(IoCall::Child(_))));
        let drop_third = turn_two
            .next(IoResult::Child(ChildOutcome::new(
                Ok::<_, AutomationError>(created(82)),
            )))
            .unwrap();
        assert!(matches!(
            drop_third,
            Next::Call(IoCall::Delete(ref keys)) if keys[0].1.as_ref() == [AUTO_PENDING_ROW, 3]
        ));
        let finished = turn_two.next(IoResult::Done).unwrap();
        assert_eq!(
            finished,
            Next::Done(MatchReport {
                scanned: 1,
                fired: 1,
                skipped: 0,
                kept: 0,
                paused: 0,
                deferred: 0,
                next_cursor: None,
            })
        );
    }

    // Definitive absence/denial yields size_bytes = None and removes the processed row.
    for head_error in [
        HeadObjectError::NoSuchKey,
        HeadObjectError::StagingSourceError(StagingSourceError::NotFound),
        HeadObjectError::StagingSourceError(StagingSourceError::AccessDenied),
    ] {
        let mut ref_op = MatchEventsOperation::new(realm);
        ref_op.config = Some(config.clone());
        ref_op.autos.push(auto.clone());
        let kind = SourceKind::DataUploaded;
        ref_op.current_row = Some((vec![AUTO_PENDING_ROW, 1], kind, RowDisposition::Drop));
        ref_op
            .rows
            .push((vec![AUTO_PENDING_ROW, 2], second_event.clone()));
        ref_op.step = MatchStep::EnrichUpload {
            automation_index: 0,
            event: Box::new(event.clone()),
            bucket: "raw".into(),
            version_id,
            key: "in/file.csv".into(),
        };
        let to_admit = ref_op
            .next(IoResult::Child(ChildOutcome::new(Err::<
                HeadObjectResult,
                HeadObjectError,
            >(head_error))))
            .unwrap();
        assert!(matches!(to_admit, Next::Call(IoCall::Child(_))));
        assert!(matches!(
            ref_op.step,
            MatchStep::Admit { ref payload, .. }
                if matches!(payload.as_ref(), TriggerPayload::DataUploaded { size_bytes: None, .. })
        ));
        let drop_first = ref_op
            .next(IoResult::Child(ChildOutcome::new(Ok::<
                AdmitOutcome,
                AutomationError,
            >(
                AdmitOutcome::AlreadySeen,
            ))))
            .unwrap();
        assert!(matches!(drop_first, Next::Call(IoCall::Delete(_))));
        assert_eq!(ref_op.report.deferred, 0);
        let read_second = ref_op.next(IoResult::Done).unwrap();
        assert!(matches!(read_second, Next::Call(IoCall::Read(_))));
        let head_second = ref_op.next(IoResult::Values(vec![None])).unwrap();
        assert!(matches!(head_second, Next::Call(IoCall::Child(_))));
        assert!(
            matches!(ref_op.step, MatchStep::EnrichUpload { ref key, .. } if key == "in/second.csv")
        );
    }
}
