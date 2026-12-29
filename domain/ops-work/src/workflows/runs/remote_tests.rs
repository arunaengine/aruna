//! Pure unit tests for remote read pin resolution, directory checks and link reads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::tests::records::{REALM, captured_input, node, user};
use aruna_core::structs::execution::job::input::{InputMode, InputSelection};
use aruna_core::structs::execution::workflow_run::{
    CacheScope, PrecapturedInput, RunState, WorkflowRunRecord,
};

// Coordinator remote reads resolve precaptured link pins to their target object version.
#[test]
fn resolves_precaptured_link() {
    let link_ver = Ulid::from_parts(2, 1);
    let target_ver = Ulid::from_parts(3, 1);
    let resolved_sel = InputSelection {
        source: InputSource::S3 {
            bucket: "data".into(),
            key: "real.dat".into(),
            version_id: Some(target_ver.to_string()),
        },
        source_node_id: Some(node(2)),
        dest_key: "data/alias.link".into(),
        mode: InputMode::Snapshot,
        container_path: None,
        name: None,
        description: None,
    };
    let mut cap = captured_input(&resolved_sel, node(2));
    cap.version_id = target_ver;
    let run = WorkflowRunRecord {
        run_id: Ulid::from_parts(1, 1),
        lineage: Ulid::from_parts(1, 1),
        group_id: aruna_core::types::GroupId::from_bytes([1; 16]),
        workflow_id: Ulid::from_parts(1, 2),
        workflow_name: "demo".into(),
        version: 1,
        realm_id: REALM,
        node_id: node(1),
        local_only: false,
        last_event_seq: 0,
        state: RunState::Running,
        created_by: user(),
        created_at_ms: 1,
        started_at_ms: None,
        finished_at_ms: None,
        error: None,
        values_json: "{}".into(),
        inputs_json: None,
        output: None,
        provenance_crate: false,
        provenance_status: None,
        provenance_document_id: None,
        outputs: Vec::new(),
        origin: None,
        parent_job_id: None,
        claim_token_digest: None,
        attempts: 1,
        steps: Vec::new(),
        resumes_run_id: None,
        repeats_run_id: None,
        cache_scope: CacheScope::Group,
        placement_site: None,
        protected: false,
        secrets: Default::default(),
        path_restrictions: None,
        captured_remote: vec![PrecapturedInput {
            pin_node_id: node(2),
            pin_bucket: "data".into(),
            pin_key: "alias.link".into(),
            pin_version_id: link_ver,
            resolved: resolved_sel,
            captured: cap,
        }],
        directory_pins: Vec::new(),
        directory_roots: Vec::new(),
        used_tools: Vec::new(),
        limits: None,
        automation: None,
        applet: None,
        session: None,
        storage_rules: Vec::new(),
        task_bucket: None,
    };
    let link_target = Target {
        bucket: "data".into(),
        key: "alias.link".into(),
        version: Some(link_ver),
        owned: false,
        node: Some(node(2)),
    };
    let op = RemoteReadOperation::new(
        run.clone(),
        link_target,
        node(2),
        DataCall::Stat {
            address: "aruna://data/alias.link".into(),
        },
    );
    assert_eq!(op.target.key, "real.dat");
    assert_eq!(op.target.version, Some(target_ver));
    assert_eq!(op.node, node(2));

    // After resume onto the former remote holder (`node(2)`), omitting `node` still resolves.
    let implicit_local = Target {
        bucket: "data".into(),
        key: "alias.link".into(),
        version: Some(link_ver),
        owned: true,
        node: None,
    };
    let resolved_local = resolve_precaptured(&run, implicit_local, node(2));
    assert_eq!(resolved_local.key, "real.dat");
    assert_eq!(resolved_local.version, Some(target_ver));
    assert!(!resolved_local.owned);
}

// An unversioned directory child resolves via `directory_pins` before an earlier explicit pin.
#[test]
fn prefers_directory_pin() {
    use aruna_core::structs::execution::workflow_run::DirectoryPin;
    let old_ver = Ulid::from_parts(2, 1);
    let new_ver = Ulid::from_parts(4, 1);
    let target_ver = Ulid::from_parts(5, 1);
    let old_sel = InputSelection {
        source: InputSource::S3 {
            bucket: "data".into(),
            key: "dir/a.txt".into(),
            version_id: Some(old_ver.to_string()),
        },
        source_node_id: Some(node(2)),
        dest_key: "data/dir/a.txt".into(),
        mode: InputMode::Snapshot,
        container_path: None,
        name: None,
        description: None,
    };
    let new_sel = InputSelection {
        source: InputSource::S3 {
            bucket: "data".into(),
            key: "dir/real.txt".into(),
            version_id: Some(target_ver.to_string()),
        },
        source_node_id: Some(node(2)),
        dest_key: "data/dir/a.txt".into(),
        mode: InputMode::Snapshot,
        container_path: None,
        name: None,
        description: None,
    };
    let mut old_cap = captured_input(&old_sel, node(2));
    old_cap.version_id = old_ver;
    let mut new_cap = captured_input(&new_sel, node(2));
    new_cap.version_id = target_ver;
    let run = WorkflowRunRecord {
        run_id: Ulid::from_parts(1, 1),
        lineage: Ulid::from_parts(1, 1),
        group_id: aruna_core::types::GroupId::from_bytes([1; 16]),
        workflow_id: Ulid::from_parts(1, 2),
        workflow_name: "demo".into(),
        version: 1,
        realm_id: REALM,
        node_id: node(1),
        local_only: false,
        last_event_seq: 0,
        state: RunState::Running,
        created_by: user(),
        created_at_ms: 1,
        started_at_ms: None,
        finished_at_ms: None,
        error: None,
        values_json: "{}".into(),
        inputs_json: None,
        output: None,
        provenance_crate: false,
        provenance_status: None,
        provenance_document_id: None,
        outputs: Vec::new(),
        origin: None,
        parent_job_id: None,
        claim_token_digest: None,
        attempts: 1,
        steps: Vec::new(),
        resumes_run_id: None,
        repeats_run_id: None,
        cache_scope: CacheScope::Group,
        placement_site: None,
        protected: false,
        secrets: Default::default(),
        path_restrictions: None,
        captured_remote: vec![
            PrecapturedInput {
                pin_node_id: node(2),
                pin_bucket: "data".into(),
                pin_key: "dir/a.txt".into(),
                pin_version_id: old_ver,
                resolved: old_sel,
                captured: old_cap,
            },
            PrecapturedInput {
                pin_node_id: node(2),
                pin_bucket: "data".into(),
                pin_key: "dir/a.txt".into(),
                pin_version_id: new_ver,
                resolved: new_sel,
                captured: new_cap,
            },
        ],
        directory_pins: vec![DirectoryPin {
            bucket: "data".into(),
            key: "dir/a.txt".into(),
            version_id: new_ver,
            source_node_id: Some(node(2)),
        }],
        directory_roots: Vec::new(),
        used_tools: Vec::new(),
        limits: None,
        automation: None,
        applet: None,
        session: None,
        storage_rules: Vec::new(),
        task_bucket: None,
    };
    let child = Target {
        bucket: "data".into(),
        key: "dir/a.txt".into(),
        version: None,
        owned: false,
        node: Some(node(2)),
    };
    let pinned = pin_directory_child(&run, child.clone(), node(1));
    assert_eq!(pinned.key, "dir/a.txt");
    assert_eq!(pinned.version, Some(new_ver));

    let resolved = resolve_precaptured(&run, child, node(1));
    assert_eq!(resolved.key, "dir/real.txt");
    assert_eq!(resolved.version, Some(target_ver));

    let explicit = Target {
        bucket: "data".into(),
        key: "dir/a.txt".into(),
        version: Some(old_ver),
        owned: false,
        node: Some(node(2)),
    };
    let explicit_res = resolve_precaptured(&run, explicit, node(1));
    assert_eq!(explicit_res.key, "dir/a.txt");
    assert_eq!(explicit_res.version, Some(old_ver));

    // RemoteReadOperation reports the admitted link version (`new_ver`) so chunk 2 pins the
    // link key with `new_ver` and still resolves to `dir/real.txt@target_ver`.
    let child_target = Target {
        bucket: "data".into(),
        key: "dir/a.txt".into(),
        version: None,
        owned: false,
        node: Some(node(2)),
    };
    let op1 = RemoteReadOperation::new(
        run.clone(),
        child_target,
        node(2),
        DataCall::Download {
            address: "s3://data/dir/a.txt".into(),
            offset: 0,
        },
    );
    assert_eq!(op1.version().as_deref(), Some(new_ver.to_string().as_str()));
    assert_eq!(op1.target.key, "dir/real.txt");
    assert_eq!(op1.target.version, Some(target_ver));

    let chunk2_target = Target {
        bucket: "data".into(),
        key: "dir/a.txt".into(),
        version: Some(new_ver),
        owned: false,
        node: Some(node(2)),
    };
    let op2 = RemoteReadOperation::new(
        run,
        chunk2_target,
        node(2),
        DataCall::Download {
            address: format!("s3://data/dir/a.txt?version={new_ver}"),
            offset: 1024,
        },
    );
    assert_eq!(op2.version().as_deref(), Some(new_ver.to_string().as_str()));
    assert_eq!(op2.target.key, "dir/real.txt");
    assert_eq!(op2.target.version, Some(target_ver));
}

fn base_run() -> WorkflowRunRecord {
    WorkflowRunRecord {
        run_id: Ulid::from_parts(1, 1),
        lineage: Ulid::from_parts(1, 1),
        group_id: aruna_core::types::GroupId::from_bytes([1; 16]),
        workflow_id: Ulid::from_parts(1, 2),
        workflow_name: "demo".into(),
        version: 1,
        realm_id: REALM,
        node_id: node(1),
        local_only: false,
        last_event_seq: 0,
        state: RunState::Running,
        created_by: user(),
        created_at_ms: 1,
        started_at_ms: None,
        finished_at_ms: None,
        error: None,
        values_json: "{}".into(),
        inputs_json: None,
        output: None,
        provenance_crate: false,
        provenance_status: None,
        provenance_document_id: None,
        outputs: Vec::new(),
        origin: None,
        parent_job_id: None,
        claim_token_digest: None,
        attempts: 1,
        steps: Vec::new(),
        resumes_run_id: None,
        repeats_run_id: None,
        cache_scope: CacheScope::Group,
        placement_site: None,
        protected: false,
        secrets: Default::default(),
        path_restrictions: None,
        captured_remote: Vec::new(),
        directory_pins: Vec::new(),
        directory_roots: Vec::new(),
        used_tools: Vec::new(),
        limits: None,
        automation: None,
        applet: None,
        session: None,
        storage_rules: Vec::new(),
        task_bucket: None,
    }
}

fn ok_meta() -> IoResult {
    IoResult::Child(aruna_core::calls::ChildOutcome::new(Ok::<
        BaoReadOutput,
        BaoReadError,
    >(
        BaoReadOutput::Metadata {
            size: 4,
            blake3: [7; 32],
            etag: None,
            hashes: Default::default(),
            policies: Vec::new(),
        },
    )))
}

fn ok_auth() -> IoResult {
    IoResult::Child(aruna_core::calls::ChildOutcome::new(Ok::<
        BaoReadOutput,
        BaoReadError,
    >(
        BaoReadOutput::Authorized,
    )))
}

fn refused_meta(reason: aruna_core::replication_protocol::BaoReadRefusal) -> IoResult {
    IoResult::Child(aruna_core::calls::ChildOutcome::new(Err::<
        BaoReadOutput,
        BaoReadError,
    >(
        BaoReadError::Refused(reason),
    )))
}

// Listing and stat authorize the original remote link pin at its holder before the target.
#[test]
fn checks_link_pin() {
    use aruna_core::calls::ChildOutcome;
    use aruna_core::replication_protocol::BaoReadRefusal;
    use aruna_core::structs::execution::workflow_run::DirectoryPin;
    use aruna_core::structs::storage::blob::BucketInfo;
    use aruna_core::structs::storage::multipart::MultipartChecksumType;

    let link_ver = Ulid::from_parts(2, 1);
    let real_ver = Ulid::from_parts(3, 1);
    let make_run = |target_node: NodeId| {
        let sel = InputSelection {
            source: InputSource::S3 {
                bucket: "other".into(),
                key: "real.txt".into(),
                version_id: Some(real_ver.to_string()),
            },
            source_node_id: Some(target_node),
            dest_key: "data/folder/alias.link".into(),
            mode: InputMode::Snapshot,
            container_path: None,
            name: None,
            description: None,
        };
        let mut cap = captured_input(&sel, target_node);
        cap.version_id = real_ver;
        let mut run = base_run();
        run.directory_roots.push(captured_root("folder/"));
        run.directory_pins.push(DirectoryPin {
            bucket: "data".into(),
            key: "folder/alias.link".into(),
            version_id: link_ver,
            source_node_id: Some(node(2)),
        });
        run.captured_remote.push(PrecapturedInput {
            pin_node_id: node(2),
            pin_bucket: "data".into(),
            pin_key: "folder/alias.link".into(),
            pin_version_id: link_ver,
            resolved: sel,
            captured: cap,
        });
        run
    };
    let dir_target = Target {
        bucket: "data".into(),
        key: "folder/".into(),
        version: None,
        owned: false,
        node: Some(node(2)),
    };

    // Revoked READ on the link omits it from List and makes folder Stat return None in 1 step.
    let run = make_run(node(3));
    let mut list = RemoteReadOperation::new(
        run.clone(),
        dir_target.clone(),
        node(2),
        DataCall::List {
            address: "s3://data/folder/".into(),
        },
    );
    let first = list.first().unwrap();
    assert!(format!("{first:?}").contains("LinkAccess"));
    assert!(format!("{first:?}").contains("folder/alias.link"));
    assert!(matches!(
        list.next(refused_meta(BaoReadRefusal::ReadDenied)).unwrap(),
        Next::Done(HostRpcResult::Failed(ContractError::Denied { .. }))
    ));

    let mut stat = RemoteReadOperation::new(
        run.clone(),
        dir_target.clone(),
        node(2),
        DataCall::Stat {
            address: "s3://data/folder/".into(),
        },
    );
    let first = stat.first().unwrap();
    assert!(format!("{first:?}").contains("LinkAccess"));
    assert!(format!("{first:?}").contains("folder/alias.link"));
    assert_eq!(
        stat.next(refused_meta(BaoReadRefusal::ReadDenied)).unwrap(),
        Next::Done(HostRpcResult::StorageStat { entry: None })
    );

    // Allowed pin followed by denied target still omits the link.
    let mut list = RemoteReadOperation::new(
        run.clone(),
        dir_target.clone(),
        node(2),
        DataCall::List {
            address: "s3://data/folder/".into(),
        },
    );
    assert!(matches!(
        list.first().unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    let second = list.next(ok_auth()).unwrap();
    assert!(format!("{second:?}").contains("real.txt"));
    assert!(matches!(
        list.next(refused_meta(BaoReadRefusal::ReadDenied)).unwrap(),
        Next::Done(HostRpcResult::Failed(ContractError::Denied { .. }))
    ));

    // Allowed pin and allowed target expose the original link name.
    let mut list = RemoteReadOperation::new(
        run,
        dir_target.clone(),
        node(2),
        DataCall::List {
            address: "s3://data/folder/".into(),
        },
    );
    assert!(matches!(
        list.first().unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    assert!(matches!(
        list.next(ok_auth()).unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    assert_eq!(
        list.next(ok_meta()).unwrap(),
        Next::Done(HostRpcResult::StorageList {
            entries: vec![ListEntry {
                name: "alias.link".into(),
                directory: false,
            }],
        })
    );

    // A remote link resolving to a local target checks the remote pin then authorizes locally.
    let local_run = make_run(node(1));
    let mut list = RemoteReadOperation::new(
        local_run,
        dir_target,
        node(2),
        DataCall::List {
            address: "s3://data/folder/".into(),
        },
    );
    let first = list.first().unwrap();
    assert!(format!("{first:?}").contains("LinkAccess"));
    assert!(format!("{first:?}").contains("folder/alias.link"));
    let second = list.next(ok_auth()).unwrap();
    assert!(format!("{second:?}").contains("ObjectAccessOperation"));
    let info = BucketInfo {
        group_id: aruna_core::types::GroupId::from_bytes([1; 16]),
        created_at: std::time::UNIX_EPOCH,
        created_by: user(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    let third = list
        .next(IoResult::Child(ChildOutcome::new(Ok::<_, CatalogError>(
            info,
        ))))
        .unwrap();
    assert!(matches!(third, Next::Call(IoCall::Read(_))));
    let fourth = list.next(IoResult::Values(vec![None])).unwrap();
    assert!(format!("{fourth:?}").contains("HeadObjectOperation"));
    let head = HeadObjectResult {
        location: None,
        metadata: Default::default(),
        source_metadata: None,
        last_refresh: None,
        version_created_at: None,
        version_id: Some(real_ver),
        resolved_version_id: Some(real_ver),
        checksum_type: MultipartChecksumType::FullObject,
        composite_hashes: Default::default(),
        part_count: None,
        source_policies: Vec::new(),
        source_binding: None,
    };
    assert_eq!(
        list.next(IoResult::Child(ChildOutcome::new(
            Ok::<_, HeadObjectError>(head)
        )))
        .unwrap(),
        Next::Done(HostRpcResult::StorageList {
            entries: vec![ListEntry {
                name: "alias.link".into(),
                directory: false,
            }],
        })
    );
}

// Direct remote file stat/download checks READ on the original link pin before the target.
#[test]
fn checks_direct_link() {
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::storage::blob::BucketInfo;

    let link_ver = Ulid::from_parts(2, 1);
    let real_ver = Ulid::from_parts(3, 1);
    let make_run = |pin_node: NodeId| {
        let sel = InputSelection {
            source: InputSource::S3 {
                bucket: "other".into(),
                key: "real.txt".into(),
                version_id: Some(real_ver.to_string()),
            },
            source_node_id: Some(node(3)),
            dest_key: "data/standalone.link".into(),
            mode: InputMode::Snapshot,
            container_path: None,
            name: None,
            description: None,
        };
        let mut cap = captured_input(&sel, node(3));
        cap.version_id = real_ver;
        let mut run = base_run();
        run.captured_remote.push(PrecapturedInput {
            pin_node_id: pin_node,
            pin_bucket: "data".into(),
            pin_key: "standalone.link".into(),
            pin_version_id: link_ver,
            resolved: sel,
            captured: cap,
        });
        run
    };

    // Standalone unversioned remote link preserves pin_version_id and checks LinkAccess first.
    let run = make_run(node(2));
    let req_target = Target {
        bucket: "data".into(),
        key: "standalone.link".into(),
        version: None,
        owned: false,
        node: Some(node(2)),
    };
    let mut denied = RemoteReadOperation::new(
        run.clone(),
        req_target.clone(),
        node(3),
        DataCall::Stat {
            address: "s3://data/standalone.link".into(),
        },
    );
    assert_eq!(
        denied.version().as_deref(),
        Some(link_ver.to_string().as_str())
    );
    let first = denied.first().unwrap();
    assert!(format!("{first:?}").contains("LinkAccess"));
    assert!(format!("{first:?}").contains("standalone.link"));
    assert!(matches!(
        denied
            .next(refused_meta(BaoReadRefusal::ReadDenied))
            .unwrap(),
        Next::Done(HostRpcResult::Failed(ContractError::Denied { .. }))
    ));

    let mut allowed = RemoteReadOperation::new(
        run,
        req_target,
        node(3),
        DataCall::Stat {
            address: "s3://data/standalone.link".into(),
        },
    );
    assert!(matches!(
        allowed.first().unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    let head = allowed.next(ok_auth()).unwrap();
    assert!(format!("{head:?}").contains("ExactVersion"));
    assert!(format!("{head:?}").contains("real.txt"));
    match allowed.next(ok_meta()).unwrap() {
        Next::Done(HostRpcResult::StorageStat { entry: Some(entry) }) => {
            assert_eq!(
                entry.version.as_deref(),
                Some(link_ver.to_string().as_str())
            );
        }
        other => panic!("expected file stat, got {other:?}"),
    }

    // Local link resolving to a remote target checks local ObjectAccess before remote Head.
    let local_run = make_run(node(1));
    let local_target = Target {
        bucket: "data".into(),
        key: "standalone.link".into(),
        version: None,
        owned: false,
        node: None,
    };
    let mut local_denied = RemoteReadOperation::new(
        local_run,
        local_target,
        node(3),
        DataCall::Stat {
            address: "s3://data/standalone.link".into(),
        },
    );
    let first = local_denied.first().unwrap();
    assert!(format!("{first:?}").contains("ObjectAccessOperation"));
    assert!(format!("{first:?}").contains("standalone.link"));
    assert!(matches!(
        local_denied
            .next(IoResult::Child(ChildOutcome::new(Err::<
                BucketInfo,
                CatalogError,
            >(
                CatalogError::Forbidden
            ))))
            .unwrap(),
        Next::Done(HostRpcResult::Failed(ContractError::Denied { .. }))
    ));
}

// Unversioned Stat on a standalone link runs LinkAccess before any folder-child fallback.
#[test]
fn prefers_link_stat() {
    use aruna_core::structs::execution::workflow_run::DirectoryPin;

    let link_ver = Ulid::from_parts(2, 1);
    let real_ver = Ulid::from_parts(3, 1);
    let idx_ver = Ulid::from_parts(4, 1);
    let sel = InputSelection {
        source: InputSource::S3 {
            bucket: "other".into(),
            key: "real.txt".into(),
            version_id: Some(real_ver.to_string()),
        },
        source_node_id: Some(node(2)),
        dest_key: "data/sample".into(),
        mode: InputMode::Snapshot,
        container_path: None,
        name: None,
        description: None,
    };
    let mut cap = captured_input(&sel, node(2));
    cap.version_id = real_ver;
    let mut run = base_run();
    run.captured_remote.push(PrecapturedInput {
        pin_node_id: node(2),
        pin_bucket: "data".into(),
        pin_key: "sample".into(),
        pin_version_id: link_ver,
        resolved: sel,
        captured: cap,
    });
    run.directory_roots.push(captured_root("sample/"));
    run.directory_pins.push(DirectoryPin {
        bucket: "data".into(),
        key: "sample/index".into(),
        version_id: idx_ver,
        source_node_id: Some(node(2)),
    });

    let file_target = Target {
        bucket: "data".into(),
        key: "sample".into(),
        version: None,
        owned: false,
        node: Some(node(2)),
    };
    let mut denied = RemoteReadOperation::new(
        run.clone(),
        file_target.clone(),
        node(2),
        DataCall::Stat {
            address: "s3://data/sample".into(),
        },
    );
    let first = denied.first().unwrap();
    assert!(format!("{first:?}").contains("LinkAccess"));
    assert!(format!("{first:?}").contains("\"sample\""));
    assert!(matches!(
        denied
            .next(refused_meta(BaoReadRefusal::ReadDenied))
            .unwrap(),
        Next::Done(HostRpcResult::Failed(ContractError::Denied { .. }))
    ));

    let mut allowed = RemoteReadOperation::new(
        run.clone(),
        file_target.clone(),
        node(2),
        DataCall::Stat {
            address: "s3://data/sample".into(),
        },
    );
    assert!(matches!(
        allowed.first().unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    let head = allowed.next(ok_auth()).unwrap();
    assert!(format!("{head:?}").contains("real.txt"));
    match allowed.next(ok_meta()).unwrap() {
        Next::Done(HostRpcResult::StorageStat { entry: Some(entry) }) => {
            assert!(!entry.directory);
            assert_eq!(
                entry.version.as_deref(),
                Some(link_ver.to_string().as_str())
            );
        }
        other => panic!("expected file stat, got {other:?}"),
    }

    // Trailing-slash Stat and List still resolve the folder children under `sample/`.
    let slash_target = Target {
        bucket: "data".into(),
        key: "sample/".into(),
        version: None,
        owned: false,
        node: Some(node(2)),
    };
    let mut dir_stat = RemoteReadOperation::new(
        run.clone(),
        slash_target,
        node(2),
        DataCall::Stat {
            address: "s3://data/sample/".into(),
        },
    );
    let first = dir_stat.first().unwrap();
    assert!(format!("{first:?}").contains("sample/index"));
    match dir_stat.next(ok_meta()).unwrap() {
        Next::Done(HostRpcResult::StorageStat { entry: Some(entry) }) => {
            assert!(entry.directory);
        }
        other => panic!("expected folder stat, got {other:?}"),
    }

    let mut list = RemoteReadOperation::new(
        run,
        file_target,
        node(2),
        DataCall::List {
            address: "s3://data/sample".into(),
        },
    );
    let first = list.first().unwrap();
    assert!(format!("{first:?}").contains("sample/index"));
    assert_eq!(
        list.next(ok_meta()).unwrap(),
        Next::Done(HostRpcResult::StorageList {
            entries: vec![ListEntry {
                name: "index".into(),
                directory: false,
            }],
        })
    );

    // Trailing-slash standalone link without directory entries still runs LinkAccess on Stat.
    let slash_sel = InputSelection {
        source: InputSource::S3 {
            bucket: "other".into(),
            key: "slash_real.txt".into(),
            version_id: Some(real_ver.to_string()),
        },
        source_node_id: Some(node(2)),
        dest_key: "data/slash_link/".into(),
        mode: InputMode::Snapshot,
        container_path: None,
        name: None,
        description: None,
    };
    let mut slash_cap = captured_input(&slash_sel, node(2));
    slash_cap.version_id = real_ver;
    let mut slash_run = base_run();
    slash_run.captured_remote.push(PrecapturedInput {
        pin_node_id: node(2),
        pin_bucket: "data".into(),
        pin_key: "slash_link/".into(),
        pin_version_id: link_ver,
        resolved: slash_sel,
        captured: slash_cap,
    });
    let mut slash_denied = RemoteReadOperation::new(
        slash_run,
        Target {
            bucket: "data".into(),
            key: "slash_link/".into(),
            version: None,
            owned: false,
            node: Some(node(2)),
        },
        node(2),
        DataCall::Stat {
            address: "s3://data/slash_link/".into(),
        },
    );
    let first = slash_denied.first().unwrap();
    assert!(format!("{first:?}").contains("LinkAccess"));
    assert!(format!("{first:?}").contains("slash_link/"));
    assert!(matches!(
        slash_denied
            .next(refused_meta(BaoReadRefusal::ReadDenied))
            .unwrap(),
        Next::Done(HostRpcResult::Failed(ContractError::Denied { .. }))
    ));
}

// Non-permission holder refusals fail remote directory listings instead of dropping files.
/// A folder that node 2 holds and that was captured at the start of a run.
fn captured_root(prefix: &str) -> aruna_core::structs::execution::workflow_run::DirectoryRoot {
    aruna_core::structs::execution::workflow_run::DirectoryRoot {
        bucket: "data".into(),
        prefix: prefix.into(),
        version_id: None,
        source_node_id: Some(node(2)),
    }
}

#[test]
fn refuses_partial_folder() {
    // Only `reads/b/` was captured, so a list of `reads/` from here would miss its other files.
    let mut run = base_run();
    run.directory_roots.push(captured_root("reads/b/"));
    run.directory_pins
        .push(aruna_core::structs::execution::workflow_run::DirectoryPin {
            bucket: "data".into(),
            key: "reads/b/c.txt".into(),
            version_id: Ulid::from_parts(2, 1),
            source_node_id: Some(node(2)),
        });
    let list = |key: &str| {
        let target = Target {
            bucket: "data".into(),
            key: key.into(),
            version: None,
            owned: false,
            node: Some(node(2)),
        };
        let address = format!("s3://data/{key}");
        let mut read =
            RemoteReadOperation::new(run.clone(), target, node(2), DataCall::List { address });
        matches!(read.first().unwrap(), Next::Done(HostRpcResult::Failed(_)))
    };
    assert!(list("reads/"));
    assert!(!list("reads/b/"));
}

#[test]
fn propagates_backend_failure() {
    use aruna_core::structs::execution::workflow_run::DirectoryPin;

    let mut run = base_run();
    run.directory_roots.push(captured_root("folder/"));
    run.directory_pins.push(DirectoryPin {
        bucket: "data".into(),
        key: "folder/a.txt".into(),
        version_id: Ulid::from_parts(2, 1),
        source_node_id: Some(node(2)),
    });
    run.directory_pins.push(DirectoryPin {
        bucket: "data".into(),
        key: "folder/b.txt".into(),
        version_id: Ulid::from_parts(2, 2),
        source_node_id: Some(node(2)),
    });
    let dir_target = Target {
        bucket: "data".into(),
        key: "folder/".into(),
        version: None,
        owned: false,
        node: Some(node(2)),
    };

    let mut list = RemoteReadOperation::new(
        run.clone(),
        dir_target.clone(),
        node(2),
        DataCall::List {
            address: "s3://data/folder/".into(),
        },
    );
    assert!(matches!(
        list.first().unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    assert!(matches!(
        list.next(refused_meta(BaoReadRefusal::BackendFailure))
            .unwrap(),
        Next::Done(HostRpcResult::Failed(ContractError::Internal { .. }))
    ));

    let mut locked = RemoteReadOperation::new(
        run.clone(),
        dir_target.clone(),
        node(2),
        DataCall::List {
            address: "s3://data/folder/".into(),
        },
    );
    assert!(matches!(
        locked.first().unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    assert!(matches!(
        locked
            .next(refused_meta(BaoReadRefusal::BucketLocked(
                Ulid::from_parts(9, 1)
            )))
            .unwrap(),
        Next::Done(HostRpcResult::Failed(ContractError::Denied { .. }))
    ));

    let mut stat = RemoteReadOperation::new(
        run,
        dir_target,
        node(2),
        DataCall::Stat {
            address: "s3://data/folder/".into(),
        },
    );
    assert!(matches!(
        stat.first().unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    assert!(matches!(
        stat.next(refused_meta(BaoReadRefusal::BackendFailure))
            .unwrap(),
        Next::Done(HostRpcResult::Failed(ContractError::Internal { .. }))
    ));

    assert!(matches!(
        read_answer(refused_meta(BaoReadRefusal::BackendFailure)).unwrap(),
        Err(ContractError::Internal { .. })
    ));
    assert!(matches!(
        read_answer(refused_meta(BaoReadRefusal::NotFound)).unwrap(),
        Err(ContractError::NotFound { .. })
    ));
    assert!(matches!(
        read_answer(refused_meta(BaoReadRefusal::InvalidTarget)).unwrap(),
        Err(ContractError::Invalid { .. })
    ));
    assert!(matches!(
        read_answer(refused_meta(BaoReadRefusal::ReadDenied)).unwrap(),
        Err(ContractError::Denied { .. })
    ));
}

// Copying a plain object without a link alias skips LinkAccess and HeadObject on any pin.
#[test]
fn copies_without_link() {
    use super::super::data::{WriteBody, WriteObjectOperation};
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::storage::blob::BucketInfo;
    use aruna_core::structs::storage::routing::NodeRouting;

    let run = base_run();
    let info = BucketInfo {
        group_id: run.group_id,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: run.created_by,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    let delivery = Target {
        bucket: "results".into(),
        key: "out.txt".into(),
        version: None,
        owned: false,
        node: None,
    };
    let remote = Target {
        bucket: "data".into(),
        key: "plain.txt".into(),
        version: Some(Ulid::from_parts(2, 1)),
        owned: false,
        node: Some(node(2)),
    };
    let mut op = WriteObjectOperation::new(
        (run.clone(), node(1)),
        NodeRouting::default(),
        delivery.clone(),
        WriteBody::Copy(remote),
    );
    assert!(matches!(op.first().unwrap(), Next::Call(IoCall::Child(_))));
    let next = op
        .next(IoResult::Child(ChildOutcome::new(Ok::<_, CatalogError>(
            info.clone(),
        ))))
        .unwrap();
    let text = format!("{next:?}");
    assert!(text.contains("GetConfigOperation"), "{text}");
    assert!(!text.contains("LinkAccess"), "{text}");

    let local = Target {
        bucket: "data".into(),
        key: "plain.txt".into(),
        version: Some(Ulid::from_parts(2, 2)),
        owned: false,
        node: None,
    };
    let mut op = WriteObjectOperation::new(
        (run, node(1)),
        NodeRouting::default(),
        delivery,
        WriteBody::Copy(local),
    );
    assert!(matches!(op.first().unwrap(), Next::Call(IoCall::Child(_))));
    let next = op
        .next(IoResult::Child(ChildOutcome::new(Ok::<_, CatalogError>(
            info.clone(),
        ))))
        .unwrap();
    assert!(
        format!("{next:?}").contains("ObjectAccessOperation"),
        "{next:?}"
    );
    let enc = op
        .next(IoResult::Child(ChildOutcome::new(Ok::<_, CatalogError>(
            info,
        ))))
        .unwrap();
    assert!(matches!(enc, Next::Call(IoCall::Read(_))));
    let after = op.next(IoResult::Values(vec![None])).unwrap();
    assert!(
        format!("{after:?}").contains("GetConfigOperation"),
        "{after:?}"
    );
}

// Stat on a precaptured remote directory marker routes through folder auth and reports a dir.
#[test]
fn stats_captured_marker() {
    use aruna_core::structs::execution::workflow_run::DirectoryRoot;

    let marker_ver = Ulid::from_parts(6, 1);
    let sel = InputSelection {
        source: InputSource::S3 {
            bucket: "data".into(),
            key: "empty_dir/".into(),
            version_id: Some(marker_ver.to_string()),
        },
        source_node_id: Some(node(2)),
        dest_key: "data/empty_dir/".into(),
        mode: InputMode::Snapshot,
        container_path: None,
        name: None,
        description: None,
    };
    let mut cap = captured_input(&sel, node(2));
    cap.version_id = marker_ver;
    let mut run = base_run();
    run.directory_roots.push(DirectoryRoot {
        bucket: "data".into(),
        prefix: "empty_dir/".into(),
        version_id: Some(marker_ver),
        source_node_id: Some(node(2)),
    });
    run.captured_remote.push(PrecapturedInput {
        pin_node_id: node(2),
        pin_bucket: "data".into(),
        pin_key: "empty_dir/".into(),
        pin_version_id: marker_ver,
        resolved: sel,
        captured: cap,
    });

    for key in ["empty_dir/", "empty_dir"] {
        let dir_target = Target {
            bucket: "data".into(),
            key: key.into(),
            version: None,
            owned: false,
            node: Some(node(2)),
        };
        let mut stat = RemoteReadOperation::new(
            run.clone(),
            dir_target.clone(),
            node(2),
            DataCall::Stat {
                address: format!("s3://data/{key}"),
            },
        );
        assert!(matches!(
            stat.first().unwrap(),
            Next::Call(IoCall::Child(_))
        ));
        match stat.next(ok_meta()).unwrap() {
            Next::Done(HostRpcResult::StorageStat { entry: Some(entry) }) => {
                assert!(entry.directory, "{key}: {entry:?}");
            }
            other => panic!("{key}: expected folder stat, got {other:?}"),
        }

        let mut denied = RemoteReadOperation::new(
            run.clone(),
            dir_target,
            node(2),
            DataCall::Stat {
                address: format!("s3://data/{key}"),
            },
        );
        assert!(matches!(
            denied.first().unwrap(),
            Next::Call(IoCall::Child(_))
        ));
        assert_eq!(
            denied
                .next(refused_meta(BaoReadRefusal::ReadDenied))
                .unwrap(),
            Next::Done(HostRpcResult::StorageStat { entry: None })
        );
    }

    let mut list = RemoteReadOperation::new(
        run,
        Target {
            bucket: "data".into(),
            key: "empty_dir/".into(),
            version: None,
            owned: false,
            node: Some(node(2)),
        },
        node(2),
        DataCall::List {
            address: "s3://data/empty_dir/".into(),
        },
    );
    assert!(matches!(
        list.first().unwrap(),
        Next::Call(IoCall::Child(_))
    ));
    assert_eq!(
        list.next(ok_meta()).unwrap(),
        Next::Done(HostRpcResult::StorageList {
            entries: Vec::new(),
        })
    );
}

// Copying a precaptured link must check LinkAccess on the link pin before reading the target.
#[test]
fn copies_check_link() {
    use super::super::data::{WriteBody, WriteObjectOperation};
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::storage::blob::BucketInfo;
    use aruna_core::structs::storage::routing::NodeRouting;

    let link_ver = Ulid::from_parts(2, 1);
    let real_ver = Ulid::from_parts(3, 1);
    let sel = InputSelection {
        source: InputSource::S3 {
            bucket: "other".into(),
            key: "real.txt".into(),
            version_id: Some(real_ver.to_string()),
        },
        source_node_id: Some(node(1)),
        dest_key: "data/standalone.link".into(),
        mode: InputMode::Snapshot,
        container_path: None,
        name: None,
        description: None,
    };
    let mut cap = captured_input(&sel, node(1));
    cap.version_id = real_ver;
    let mut run = base_run();
    run.captured_remote.push(PrecapturedInput {
        pin_node_id: node(2),
        pin_bucket: "data".into(),
        pin_key: "standalone.link".into(),
        pin_version_id: link_ver,
        resolved: sel,
        captured: cap,
    });
    let info = BucketInfo {
        group_id: run.group_id,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: run.created_by,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    let delivery = Target {
        bucket: "results".into(),
        key: "out.txt".into(),
        version: None,
        owned: false,
        node: None,
    };
    let link = Target {
        bucket: "data".into(),
        key: "standalone.link".into(),
        version: Some(link_ver),
        owned: false,
        node: Some(node(2)),
    };
    let mut op = WriteObjectOperation::new(
        (run, node(1)),
        NodeRouting::default(),
        delivery,
        WriteBody::Copy(link),
    );
    assert!(matches!(op.first().unwrap(), Next::Call(IoCall::Child(_))));
    let next = op
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            BucketInfo,
            CatalogError,
        >(info))))
        .unwrap();
    assert!(format!("{next:?}").contains("LinkAccess"), "{next:?}");
}

// A link whose target another node holds is read and copied from that node. The read answers with
// the version of the link, by which the next chunk is asked.
#[test]
fn reads_far_target() {
    use super::super::data::{ReadDataOperation, WriteBody, WriteObjectOperation};
    use super::super::tests::{child, sample_run};
    use aruna_core::structs::execution::source_access::SourceMetadata;
    use aruna_core::structs::identity::realm::RealmConfigDocument;
    use aruna_core::structs::storage::blob::BucketInfo;
    use aruna_core::structs::storage::link::LinkTarget;
    use aruna_core::structs::storage::routing::{NodeRouting, RoutingSnapshot};
    use aruna_ops_data::s3::object::get::{GetObjectError, GetObjectResult, LinkedVersion};
    use aruna_ops_identity::document_repository::GetConfigError;
    use aruna_ops_identity::groups::routing::RoutingInputsError;
    use aruna_ops_identity::placement::policy::gate::{GateContext, GateContextError};

    let run = sample_run();
    let (local, epoch) = (run.node_id, std::time::SystemTime::UNIX_EPOCH);
    let (link_ver, target_ver) = (Ulid::from_parts(8, 1), Ulid::from_parts(9, 1));
    let info = BucketInfo {
        group_id: run.group_id,
        created_at: epoch,
        created_by: run.created_by,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    let linked = || {
        let arn = VersionedObjectArn {
            realm_id: run.realm_id,
            node_id: node(9),
            bucket: "far".into(),
            key: "plan.txt".into(),
            version: target_ver,
        };
        let group_id = run.group_id;
        let linked = LinkedVersion {
            version_id: link_ver,
            source: LinkTarget { arn, group_id }.binding(),
            recorded: SourceMetadata {
                content_length: 4,
                content_type: None,
                etag: None,
                last_modified: None,
                source_version: None,
                digests: Default::default(),
            },
            last_refresh: epoch,
            metadata: Default::default(),
            source_policies: Vec::new(),
        };
        child(Err::<GetObjectResult, _>(GetObjectError::Link(Box::new(
            linked,
        ))))
    };
    let far = |call: &Next<HostRpcResult>| {
        let call = format!("{call:?}");
        call.contains("plan.txt") && call.contains(&format!("{:?}", node(9)))
    };

    let address = "s3://data/a.link".to_owned();
    let call = DataCall::Download { address, offset: 0 };
    let mut read = ReadDataOperation::new(run.clone(), local, call);
    read.first().unwrap();
    read.next(child(Ok::<_, CatalogError>(info.clone())))
        .unwrap();
    read.next(IoResult::Values(vec![None])).unwrap();
    let asked = read.next(linked()).unwrap();
    assert!(far(&asked), "{asked:?}");
    let chunk = |version: Ulid| HostRpcResult::StorageChunk {
        bytes: b"plan".to_vec(),
        eof: true,
        version: Some(version.to_string()),
    };
    let answer = read.next(child(Ok::<_, CatalogError>(chunk(target_ver))));
    assert_eq!(answer.unwrap(), Next::Done(chunk(link_ver)));

    let place = |bucket: &str, key: &str| Target {
        bucket: bucket.into(),
        key: key.into(),
        version: None,
        owned: false,
        node: None,
    };
    let mut copy = WriteObjectOperation::new(
        (run.clone(), local),
        NodeRouting::default(),
        place("results", "out.txt"),
        WriteBody::Copy(place("data", "a.link")),
    );
    copy.first().unwrap();
    for _ in ["the output bucket", "the bucket of the link"] {
        copy.next(child(Ok::<_, CatalogError>(info.clone())))
            .unwrap();
    }
    copy.next(IoResult::Values(vec![None])).unwrap();
    let prepare = |copy: &mut WriteObjectOperation| {
        copy.next(child(Ok::<_, GetConfigError>(RealmConfigDocument::new(
            run.realm_id,
            Vec::new(),
            1,
        ))))
        .unwrap();
        let routing = RoutingSnapshot::new(run.group_id, NodeRouting::default().catalog);
        copy.next(child(Ok::<_, RoutingInputsError>(routing)))
            .unwrap();
        copy.next(child(Ok::<Option<GateContext>, GateContextError>(None)))
            .unwrap()
    };
    prepare(&mut copy);
    copy.next(linked()).unwrap();
    let asked = prepare(&mut copy);
    assert!(far(&asked), "{asked:?}");
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(aruna_core::calls::ChildOutcome::new(result))
}

/// The search for the node of a name that starts with "z", up to the node that coordinates it.
fn finding(version: Option<Ulid>, describe: bool) -> (FindPartOperation, PartNext) {
    use aruna_ops_data::distribution::test_record::{binding, record};

    let mut bucket = aruna_test_harness::s3::bucket_info(Ulid::from_parts(2, 2), user());
    bucket.distribution = Some(binding(&record(true).0, 1, 5));
    let target = Target {
        bucket: "data".into(),
        key: "z.txt".into(),
        version,
        owned: false,
        node: None,
    };
    let mut find = FindPartOperation::new(creator_auth(&base_run()), node(1), target);
    if describe {
        find = find.described();
    }
    find.first().unwrap();
    find.next(child(Ok::<_, GetBucketError>(bucket))).unwrap();
    let routed = find.next(there(2));
    match version {
        Some(_) => {
            let copy = find.next(child(Err::<HeadObjectResult, _>(
                HeadObjectError::NoSuchVersion,
            )));
            (find, copy)
        }
        None => (find, routed),
    }
}

fn there(seed: u8) -> IoResult {
    child(Ok::<_, GuardError>(Some((Ulid::nil(), node(seed)))))
}

// An exact version needs only the node. The current one is asked there, and a refusal is asked
// again once at the node that coordinates the name by then.
#[test]
fn finds_coordinating_node() {
    let version = Some(Ulid::from_parts(3, 1));
    let (_, exact) = finding(version, false);
    let Ok(Next::Done(PartAnswer::There(holder, target))) = exact else {
        panic!("{exact:?}");
    };
    assert_eq!(
        (holder, target.node, target.version),
        (node(2), Some(node(2)), version)
    );

    let told = |version_id| LocationSummary {
        version_id,
        group_id: Some(Ulid::from_parts(2, 2)),
        ..LocationSummary::absent()
    };
    let (mut gone, asked) = finding(None, false);
    assert!(matches!(asked, Ok(Next::Call(IoCall::Child(_)))));
    let missing = gone.next(child(Ok::<_, LocationSummaryError>(told(None))));
    assert_eq!(missing, Ok(Next::Done(PartAnswer::Missing)));

    let denied = || child(Err::<LocationSummary, _>(LocationSummaryError::Denied));
    let (mut moved, _) = finding(None, false);
    assert!(matches!(moved.next(denied()), Ok(Next::Call(_))));
    moved.next(there(4)).unwrap();
    let found = moved.next(child(Ok::<_, LocationSummaryError>(told(version))));
    assert!(matches!(found, Ok(Next::Done(PartAnswer::There(holder, _))) if holder == node(4)));

    let (mut refused, _) = finding(None, false);
    refused.next(denied()).unwrap();
    refused.next(there(2)).unwrap();
    let Ok(Next::Done(PartAnswer::Refused(error))) = refused.next(denied()) else {
        panic!("a second refusal stands");
    };
    assert!(
        error.to_string().contains("moving to another node"),
        "{error}"
    );
}

// A listing asks the other nodes with the session of the person, which their rules may refuse or
// demand; without a session they learn of none.
#[test]
fn lists_with_session() {
    use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
    use aruna_ops_data::distribution::test_record::{binding, record};

    let mut bucket = aruna_test_harness::s3::bucket_info(Ulid::from_parts(2, 2), user());
    bucket.distribution = Some(binding(&record(true).0, 1, 5));
    for (kind, credential_id) in [
        (Some(SessionKind::Assistant), ":assistant:one"),
        (Some(SessionKind::Portal), ":portal:one"),
        (None, ""),
    ] {
        let mut auth = creator_auth(&base_run());
        auth.session = kind.map(|kind| SessionRef {
            sid: "one".into(),
            kind,
            name: None,
            via: None,
        });
        let place = (node(1), REALM);
        let request = ListRequest {
            bucket: "data".into(),
            prefix: Some("dir/".into()),
            delimiter: None,
            cursor: None,
            limit: 10,
            partial: false,
        };
        let mut list = ListFolderOperation::new(&auth, place, &bucket, request.clone());
        list.stamp(1_000_000);
        let expiry = 1_000 + LISTING_SECS;
        let caller = MemberAccess::Delegated(DelegatedCaller {
            user_id: auth.user_id,
            group_id: bucket.group_id,
            credential_id: credential_id.into(),
            restrictions: None,
            credential_expiry: expiry,
        });
        let person = Some((&auth, expiry));
        let page =
            ObjectPageOperation::<RangeEntry>::new(list.node, caller, &bucket, person, request);
        let asked = Next::Call(IoCall::child(page.hiding_unreadable(false)));
        assert!(list.first() == Ok(asked), "{credential_id}");
    }
}

// As over S3: a silent node leaves the current version to a complete copy here, and an exact one is
// read from here at once. A node that does not coordinate the name any more is no refusal.
#[test]
fn copy_stands_in() {
    use aruna_core::structs::storage::distribution::route::ReadRoute;

    for (kept, here) in [
        (ReadRoute::Local { catching_up: false }, true),
        (ReadRoute::Local { catching_up: true }, false),
        (
            ReadRoute::Holder {
                range_id: Ulid::nil(),
                node_id: node(2),
            },
            false,
        ),
    ] {
        let (mut find, _) = finding(None, false);
        let silent = child(Err::<LocationSummary, _>(LocationSummaryError::PeerDenied));
        assert!(matches!(find.next(silent), Ok(Next::Call(_))));
        match find.next(child(Ok::<_, GuardError>(kept))) {
            Ok(Next::Done(PartAnswer::Here)) => assert!(here),
            Ok(Next::Done(PartAnswer::Refused(error))) => {
                assert!(
                    !here && error.to_string().contains("does not answer"),
                    "{error}"
                );
            }
            other => panic!("{other:?}"),
        }
    }

    let untold = || child(Ok::<_, LocationSummaryError>(LocationSummary::absent()));
    let (mut moving, _) = finding(None, false);
    moving.next(untold()).unwrap();
    moving.next(there(2)).unwrap();
    let Ok(Next::Done(PartAnswer::Refused(error))) = moving.next(untold()) else {
        panic!("a moving part is no missing file");
    };
    let later = matches!(&error, ContractError::Internal { message }
        if message.contains("is moving to another node; try again later"));
    assert!(later, "{error:?}");
    // A report of changes takes no copy here, which may lag behind.
    let (find, _) = finding(None, false);
    let silent = child(Err::<LocationSummary, _>(LocationSummaryError::PeerDenied));
    let told = find.from_owner().next(silent);
    assert!(matches!(told, Ok(Next::Done(PartAnswer::Refused(_)))));
}

// A copy here may still have a file that the coordinating node has no more. The file is missing.
#[test]
fn deleted_file_missing() {
    use super::super::data::ReadDataOperation;
    use aruna_core::structs::storage::distribution::snapshot::DistributionView;
    use aruna_ops_data::distribution::test_record::{binding, replicated};

    let (snapshot, bytes) = replicated(true, 1);
    let mut bucket = aruna_test_harness::s3::bucket_info(Ulid::from_parts(2, 2), user());
    bucket.distribution = Some(binding(&snapshot, 1, 5));
    let address = "s3://data/z.txt".to_owned();
    let missing = |call| {
        let mut read = ReadDataOperation::new(base_run(), node(1), call);
        read.first().unwrap();
        read.next(child(Ok::<_, CatalogError>(bucket.clone())))
            .unwrap();
        read.next(child(Ok::<_, CatalogError>(PartAnswer::Missing)))
            .unwrap();
        let next = read.next(IoResult::Values(vec![None])).unwrap();
        (read, next)
    };
    let (mut stat, _) = missing(DataCall::Stat {
        address: address.clone(),
    });
    let view = DistributionView::from_bytes(&bytes).unwrap();
    stat.next(child(Ok::<_, GuardError>(view))).unwrap();
    let listed = ObjectPage::<RangeEntry>::default();
    let told = stat.next(child(Ok::<_, CatalogError>(listed)));
    assert_eq!(
        told,
        Ok(Next::Done(HostRpcResult::StorageStat { entry: None }))
    );
    let (_, read) = missing(DataCall::Download { address, offset: 0 });
    let gone = matches!(
        read,
        Next::Done(HostRpcResult::Failed(ContractError::NotFound { .. }))
    );
    assert!(gone, "{read:?}");
}

// A run holds the storage rules of a file of another node before it learns anything about it, so
// they choose the saved results that its tasks may take.
#[test]
fn stat_adds_rules() {
    let (_, exact) = finding(Some(Ulid::from_parts(3, 1)), false);
    let Ok(Next::Done(PartAnswer::There(holder, target))) = exact else {
        panic!("{exact:?}");
    };
    let rule = aruna_core::structs::placement::policy::PlacementPolicyRef {
        policy_id: Ulid::from_parts(5, 5),
        digest: [5; 32],
    };
    let stat = DataCall::Stat {
        address: "s3://data/z.txt".into(),
    };
    let governed = BaoReadOutput::Metadata {
        size: 4,
        blake3: [7; 32],
        etag: None,
        hashes: Default::default(),
        policies: vec![rule],
    };
    let mut read = RemoteReadOperation::new(base_run(), target, holder, stat);
    read.first().unwrap();
    let adding = read.next(child(Ok::<_, BaoReadError>(governed)));
    assert!(
        matches!(adding, Ok(Next::Call(IoCall::Child(_)))),
        "{adding:?}"
    );
    let told = read.next(child(Ok::<_, CatalogError>(vec![rule])));
    assert!(matches!(
        told,
        Ok(Next::Done(HostRpcResult::StorageStat { entry: Some(entry) })) if entry.size == 4
    ));
}

// A file that its node no longer has may only be moving, so it is an error and not a missing file.
// One without a verified checksum would be copied to where others can read it.
#[test]
fn moved_file_fails() {
    use super::super::data::ReadDataOperation;

    let answered = |answer: HostRpcResult| {
        use aruna_ops_data::distribution::test_record::{binding, record};
        let mut bucket = aruna_test_harness::s3::bucket_info(Ulid::from_parts(2, 2), user());
        bucket.distribution = Some(binding(&record(true).0, 1, 5));
        let address = format!("s3://data/z.txt?version={}", Ulid::from_parts(3, 1));
        let mut read = ReadDataOperation::new(base_run(), node(1), DataCall::Stat { address });
        read.first().unwrap();
        read.next(child(Ok::<_, CatalogError>(bucket))).unwrap();
        let (_, exact) = finding(Some(Ulid::from_parts(3, 1)), false);
        let Ok(Next::Done(found)) = exact else {
            panic!("{exact:?}");
        };
        read.next(child(Ok::<_, CatalogError>(found))).unwrap();
        read.next(child(Ok::<_, CatalogError>(answer))).unwrap()
    };
    let message = "gone".to_string();
    let gone = answered(HostRpcResult::Failed(ContractError::NotFound { message }));
    assert!(matches!(
        gone,
        Next::Done(HostRpcResult::Failed(ContractError::Internal { .. }))
    ));
    for (sha256, passed) in [(None, false), (Some("aa".to_string()), true)] {
        let entry = Some(StorageEntry {
            sha256,
            directory: false,
            ..super::super::data::folder_entry()
        });
        let told = answered(HostRpcResult::StorageStat { entry });
        let refused = matches!(told, Next::Done(HostRpcResult::Failed(_)));
        assert_eq!(refused, !passed, "{told:?}");
    }
}

// A task input takes over the storage rules of the file and has no grant. A rule that forbids the
// node of the run is named, and a file that is gone is not taken as missing.
#[test]
fn describes_task_input() {
    let version = Ulid::from_parts(3, 1);
    let rule = aruna_core::structs::placement::policy::PlacementPolicyRef {
        policy_id: Ulid::from_parts(5, 5),
        digest: [5; 32],
    };
    let told = |answer: Result<BaoReadOutput, BaoReadError>| {
        let (mut find, asked) = finding(Some(version), true);
        assert!(matches!(asked, Ok(Next::Call(IoCall::Child(_)))));
        find.next(child(answer))
    };
    let governed = told(Ok(BaoReadOutput::Metadata {
        size: 4,
        blake3: [7; 32],
        etag: None,
        hashes: Default::default(),
        policies: vec![rule],
    }));
    let Ok(Next::Done(PartAnswer::Described(captured))) = governed else {
        panic!("{governed:?}");
    };
    assert_eq!(captured.policies, vec![rule]);
    assert_eq!(
        (captured.source_node_id, captured.version_id),
        (node(2), version)
    );
    assert_eq!(captured.source_group_id, Ulid::from_parts(2, 2));
    assert!(captured.grant.is_none());

    let policy_ids = vec![rule.policy_id];
    let ruled = told(Err(BaoReadError::PolicyDenied { policy_ids }));
    let Ok(Next::Done(PartAnswer::Ruled(CatalogError::StorageRules(forbidden)))) = ruled else {
        panic!("{ruled:?}");
    };
    assert!(
        forbidden.contains("which does not allow node"),
        "{forbidden}"
    );
    assert!(
        forbidden.contains(&rule.policy_id.to_string()),
        "{forbidden}"
    );
    let gone = told(Err(BaoReadError::Refused(BaoReadRefusal::NotFound)));
    let kept = matches!(
        gone,
        Ok(Next::Done(PartAnswer::Refused(
            ContractError::Internal { .. }
        )))
    );
    assert!(kept, "{gone:?}");
}
