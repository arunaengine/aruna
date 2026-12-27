//! Tests of the storage rules of runs: what a start takes over or refuses, and that the set of a
//! run only grows, also through copies of the run and runs that follow it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::SystemTime;

use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    BLOB_VERSIONS_KEYSPACE, JOB_KEYSPACE, NODE_SUBJECT_KEYSPACE, POLICY_CACHE_KEYSPACE,
    RUN_EVENT_KEYSPACE, S3_BUCKET_KEYSPACE, WORKFLOW_RUN_KEYSPACE,
};
use aruna_core::structs::execution::source_access::SourceMetadata;
use aruna_core::structs::execution::workflow_run::{RunState, WorkflowRunRecord, run_key};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::placement::node_subject::{NODE_SUBJECT_KEY, NodeSubjectRecord};
use aruna_core::structs::placement::policy::{PlacementPolicyRef, VerifiedPolicy};
use aruna_core::structs::storage::blob::{BlobVersion, BucketInfo, VersionKey};
use aruna_core::structs::storage::link::LinkTarget;
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_ops_data::s3::object::link::{CreateLinkOperation, LinkCaller, LinkNode, LinkSource};
use aruna_ops_identity::placement::policy::cache::{PolicyCacheEntry, cache_key};
use aruna_ops_identity::tests::policy::{residency, signed_document, subject};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{read_value, scan_prefix, seed_bucket, with_blob};
use aruna_workflow_contract::{ContractError, HostRpcRequest, HostRpcResult};
use serde_json::{Value, json};
use ulid::Ulid;

use super::super::control::{Follow, FollowRunOperation};
use super::super::data::{Target, WriteBody, WriteObjectOperation, address_of, resolve};
use super::super::run::AnswerCallOperation;
use super::super::tests::{Runs, runs, seed_object, seed_version};
use super::super::{ChangeRunOperation, RunChange};
use super::AddRulesOperation;
use crate::workflows::CatalogError;
use crate::workflows::tests::write;

const HERE: &str = "giessen";
const ELSEWHERE: &str = "berlin";

/// Lets the node of the runs stand at `location` and know `policies`.
pub(in super::super) async fn govern(runs: &Runs, location: &str, policies: &[VerifiedPolicy]) {
    let context = &runs.fixture.context;
    let record = NodeSubjectRecord::seed(subject(runs.fixture.node, location)).unwrap();
    let key = NODE_SUBJECT_KEY.to_vec();
    write(
        context,
        NODE_SUBJECT_KEYSPACE,
        key,
        record.to_bytes().unwrap(),
    )
    .await;
    for policy in policies {
        let document = signed_document(runs.fixture.alice.realm_id, policy, 3);
        let entry = PolicyCacheEntry::verified(&document, 0).to_bytes().unwrap();
        let key = cache_key(&policy.policy_ref()).to_vec();
        write(context, POLICY_CACHE_KEYSPACE, key, entry).await;
    }
}

/// Stores a file of the output bucket with rules and answers its exact address.
async fn ruled(runs: &Runs, seed: u8, rules: &[PlacementPolicyRef]) -> String {
    let (key, version) = (format!("in/{seed}.txt"), Ulid::from_bytes([seed; 16]));
    seed_object(runs, "results", &key, version).await;
    set_rules(runs, &VersionKey::new("results", &key, version), rules).await;
    address_of("results", &key, Some(version))
}

/// Gives a stored version its rules.
async fn set_rules(runs: &Runs, file: &VersionKey, rules: &[PlacementPolicyRef]) {
    let (context, row) = (&runs.fixture.context, file.to_bytes().unwrap());
    let stored = read_value(&context.storage_handle, BLOB_VERSIONS_KEYSPACE, row.clone()).await;
    let mut version = BlobVersion::from_bytes(&stored.unwrap()).unwrap();
    version.placement_policies = rules.to_vec();
    let version = version.to_bytes().unwrap();
    write(context, BLOB_VERSIONS_KEYSPACE, row, version).await;
}

/// Gives the output bucket a rule.
async fn rule_bucket(runs: &Runs, policy: &VerifiedPolicy) {
    let (context, row) = (&runs.fixture.context, b"results".to_vec());
    let stored = read_value(&context.storage_handle, S3_BUCKET_KEYSPACE, row.clone()).await;
    let mut bucket = BucketInfo::from_bytes(&stored.unwrap()).unwrap();
    bucket.placement_policies = vec![policy.policy_ref()];
    let bucket = bucket.to_bytes().unwrap();
    write(context, S3_BUCKET_KEYSPACE, row, bucket).await;
}

async fn start(runs: &Runs, values: Value) -> Result<WorkflowRunRecord, CatalogError> {
    let started = runs.start(&runs.fixture.alice, runs.request(None, values));
    started.await.map(|admitted| admitted.record)
}

fn refused(result: Result<WorkflowRunRecord, CatalogError>) -> String {
    match result {
        Err(CatalogError::StorageRules(reason)) => reason,
        other => panic!("expected a refusal for storage rules, got {other:?}"),
    }
}

async fn end(runs: &Runs, run: &WorkflowRunRecord, state: RunState) {
    let change = RunChange::State { state, error: None };
    let change = ChangeRunOperation::new(run.run_id, vec![change]);
    drive(change, &runs.fixture.context).await.unwrap();
}

fn follow(runs: &Runs, run: &WorkflowRunRecord, how: Follow) -> FollowRunOperation {
    FollowRunOperation::new(&runs.fixture.alice, runs.serving(), run.run_id, how)
}

// Rules that together leave this node out refuse the start before anything is stored, with the
// file, the rule and the node in the reason; so does a rule that another group owns.
#[tokio::test]
async fn refuses_contradicting_start() {
    let runs = runs().await;
    let (near, far) = (residency(41, HERE), residency(42, ELSEWHERE));
    let owned = residency(43, HERE).policy().clone();
    let owned = VerifiedPolicy::verify(owned.owned_by(runs.fixture.group_b).unwrap()).unwrap();
    govern(&runs, HERE, &[near.clone(), far.clone(), owned.clone()]).await;
    let first = ruled(&runs, 1, &[near.policy_ref()]).await;
    let second = ruled(&runs, 2, &[far.policy_ref()]).await;
    let third = ruled(&runs, 3, &[owned.policy_ref()]).await;

    for (file, key, rule) in [(second, "in/2.txt", &far), (third, "in/3.txt", &owned)] {
        let values = json!({"message": "Hola", "one": first.clone(), "two": [file]});
        let reason = refused(start(&runs, values).await);
        let rule = rule.policy_ref().policy_id.to_string();
        for part in [key, &rule, &runs.fixture.node.to_string()] {
            assert!(reason.contains(part), "{part} is missing in: {reason}");
        }
    }
    let storage = &runs.fixture.context.storage_handle;
    for space in [WORKFLOW_RUN_KEYSPACE, RUN_EVENT_KEYSPACE, JOB_KEYSPACE] {
        assert!(scan_prefix(storage, space, &[]).await.is_empty(), "{space}");
    }

    let run = start(&runs, json!({"message": "Hola", "one": first})).await;
    assert_eq!(run.unwrap().storage_rules, vec![near.policy_ref()]);
}

// A run starts with the rules of its output bucket, which all its files get. Else a later step
// would look for saved results under other rules than the ones it saves them with. A bucket whose
// rule leaves this node out refuses the start too.
#[tokio::test]
async fn starts_with_bucket() {
    let runs = runs().await;
    let (near, bucket) = (residency(41, HERE), residency(45, HERE));
    let (far, unknown) = (residency(42, ELSEWHERE), residency(46, HERE));
    govern(&runs, HERE, &[near.clone(), bucket.clone(), far.clone()]).await;
    let file = ruled(&runs, 1, &[near.policy_ref()]).await;
    rule_bucket(&runs, &bucket).await;
    let run = start(&runs, json!({"message": "Hola"})).await.unwrap();
    assert_eq!(run.storage_rules, vec![bucket.policy_ref()]);
    let run = start(&runs, json!({"message": "Hola", "file": file})).await;
    let both = vec![near.policy_ref(), bucket.policy_ref()];
    assert_eq!(run.unwrap().storage_rules, both);

    rule_bucket(&runs, &far).await;
    let reason = refused(start(&runs, json!({"message": "Hola"})).await);
    assert!(reason.contains("the output bucket results"), "{reason}");

    // Callers pass this reason on to visitors of an applet, so it names no bucket, file or rule.
    rule_bucket(&runs, &unknown).await;
    let Err(CatalogError::Unavailable(reason)) = start(&runs, json!({"message": "Hola"})).await
    else {
        panic!("a rule that cannot be loaded is a passing fault");
    };
    let rule = unknown.policy_ref().policy_id.to_string();
    for hidden in ["results", &rule] {
        assert!(!reason.contains(hidden), "{hidden} is in: {reason}");
    }
}

// Any number of files may share a rule, while a ninth different rule is refused as such.
#[tokio::test]
async fn joins_shared_rules() {
    let runs = runs().await;
    let policies: Vec<_> = (50..59).map(|seed| residency(seed, HERE)).collect();
    govern(&runs, HERE, &policies).await;
    let shared = policies[0].policy_ref();
    let mut files = Vec::new();
    for seed in 1..=17 {
        files.push(ruled(&runs, seed, &[shared]).await);
    }
    let run = start(&runs, json!({"message": "Hola", "files": files})).await;
    assert_eq!(run.unwrap().storage_rules, vec![shared]);

    let mut files = Vec::new();
    for (seed, policy) in (21..).zip(&policies) {
        files.push(ruled(&runs, seed, &[policy.policy_ref()]).await);
    }
    let reason = refused(start(&runs, json!({"message": "Hola", "files": files})).await);
    assert!(
        reason.contains("more than 8 different storage rules"),
        "{reason}"
    );
}

// Only what the run really gets counts: neither an address that a pin replaced nor the target of
// a link that the caller may not read. A link counts with its own rules, and a readable target
// under the name of its link.
#[tokio::test]
async fn ignores_unread_files() {
    let runs = runs().await;
    let (far, hidden) = (residency(42, ELSEWHERE), residency(44, ELSEWHERE));
    let near = residency(41, HERE);
    govern(&runs, HERE, &[far.clone(), hidden.clone(), near.clone()]).await;
    let strict = ruled(&runs, 1, &[far.policy_ref()]).await;
    ruled(&runs, 2, &[]).await;
    let pin = json!({
        "bucket": "results", "key": "in/2.txt", "version_id": Ulid::from_bytes([2; 16]).to_string()
    });
    let values = json!({"message": "Hola", "file": strict});
    let mut request = runs.request(None, values);
    request.inputs_json = Some(json!({"file": pin}).to_string());
    let run = runs.start(&runs.fixture.alice, request).await.unwrap();
    assert_eq!(run.record.storage_rules, Vec::new());

    let (context, bob) = (&runs.fixture.context, runs.fixture.bob.user_id);
    seed_bucket(context, "secret", runs.fixture.group_b, bob, Vec::new()).await;
    let link = |bucket: &str, key: &str, seed: u8, group_id| {
        let target = LinkTarget {
            arn: VersionedObjectArn {
                realm_id: runs.fixture.alice.realm_id,
                node_id: runs.fixture.node,
                bucket: bucket.into(),
                key: key.into(),
                version: Ulid::from_bytes([seed; 16]),
            },
            group_id,
        };
        Some(target.binding())
    };
    let secret = VersionKey::new("secret", "plan.txt", Ulid::from_bytes([5; 16]));
    seed_object(&runs, "secret", "plan.txt", secret.version_id).await;
    set_rules(&runs, &secret, &[hidden.policy_ref()]).await;

    let closed = Ulid::from_bytes([6; 16]);
    let target = link("secret", "plan.txt", 5, runs.fixture.group_b);
    seed_version(&runs, ("results", "closed.txt", closed), target).await;
    let closed = address_of("results", "closed.txt", Some(closed));
    let run = start(&runs, json!({"message": "Hola", "file": closed})).await;
    assert_eq!(run.unwrap().storage_rules, Vec::new());

    let own = VersionKey::new("results", "own.txt", Ulid::from_bytes([8; 16]));
    let target = link("results", "in/2.txt", 2, runs.fixture.group_a);
    let metadata = SourceMetadata {
        content_length: 4,
        content_type: None,
        etag: None,
        last_modified: None,
        source_version: None,
        digests: Default::default(),
    };
    let (alice, epoch) = (runs.fixture.alice.user_id, SystemTime::UNIX_EPOCH);
    let version = BlobVersion::reference(target.unwrap(), metadata, epoch, alice, epoch);
    seed_version(&runs, ("results", "own.txt", own.version_id), None).await;
    let (row, version) = (own.to_bytes().unwrap(), version.to_bytes().unwrap());
    write(context, BLOB_VERSIONS_KEYSPACE, row, version).await;
    set_rules(&runs, &own, &[near.policy_ref()]).await;
    let own = address_of("results", "own.txt", Some(own.version_id));
    let run = start(&runs, json!({"message": "Hola", "file": own})).await;
    assert_eq!(run.unwrap().storage_rules, vec![near.policy_ref()]);

    let open = Ulid::from_bytes([7; 16]);
    let target = link("results", "in/1.txt", 1, runs.fixture.group_a);
    seed_version(&runs, ("results", "open.txt", open), target).await;
    let open = address_of("results", "open.txt", Some(open));
    let reason = refused(start(&runs, json!({"message": "Hola", "file": open})).await);
    assert!(reason.contains("results/open.txt"), "{reason}");
}

// A resumed run goes on with the rules of the run before it, also of one of another node, and is
// checked again, while a repeated one starts with those of its own files.
#[tokio::test]
async fn follows_with_rules() {
    let runs = runs().await;
    let (named, found) = (residency(41, HERE), residency(45, HERE));
    govern(&runs, HERE, &[named.clone(), found.clone()]).await;
    let file = ruled(&runs, 1, &[named.policy_ref()]).await;
    let run = start(&runs, json!({"message": "Hola", "file": file})).await;
    let run = run.unwrap();
    let context = &runs.fixture.context;
    let change = vec![RunChange::Rules(vec![found.policy_ref()])];
    drive(ChangeRunOperation::new(run.run_id, change), context)
        .await
        .unwrap();
    end(&runs, &run, RunState::Failed).await;

    let resumed = drive(follow(&runs, &run, Follow::Resume), context).await;
    let both = vec![named.policy_ref(), found.policy_ref()];
    assert_eq!(resumed.unwrap().storage_rules, both);
    let repeated = drive(follow(&runs, &run, Follow::Repeat), context).await;
    assert_eq!(repeated.unwrap().storage_rules, vec![named.policy_ref()]);

    // The copy of a run of another node, which found a rule while it worked there.
    let copy = WorkflowRunRecord {
        run_id: Ulid::from_bytes([42; 16]),
        node_id: aruna_ops_identity::testing::node(9),
        state: RunState::Failed,
        values_json: json!({"message": "Hola"}).to_string(),
        storage_rules: vec![found.policy_ref()],
        ..run.clone()
    };
    let row = run_key(copy.run_id).to_vec();
    write(
        context,
        WORKFLOW_RUN_KEYSPACE,
        row,
        copy.to_bytes().unwrap(),
    )
    .await;
    let resumed = drive(follow(&runs, &copy, Follow::Resume), context).await;
    let resumed = resumed.unwrap();
    assert_eq!(resumed.node_id, runs.fixture.node);
    assert_eq!(resumed.storage_rules, vec![found.policy_ref()]);

    govern(&runs, ELSEWHERE, &[]).await;
    let reason = refused(drive(follow(&runs, &run, Follow::Resume), context).await);
    assert!(reason.contains("in/1.txt"), "{reason}");
    assert!(reason.contains(&runs.fixture.node.to_string()), "{reason}");
    // Another member may resume a run whose files they may not know, so its rule stays unnamed.
    let reason = refused(drive(follow(&runs, &copy, Follow::Resume), context).await);
    let rule = found.policy_ref().policy_id.to_string();
    assert!(reason.contains("the resumed run read"), "{reason}");
    assert!(!reason.contains(&rule), "{reason}");
}

// Rules that two reads add at the same time both stay, and one that is known writes nothing.
#[tokio::test]
async fn keeps_parallel_rules() {
    let runs = runs().await;
    let (one, two) = (residency(41, HERE), residency(45, HERE));
    govern(&runs, HERE, &[one.clone(), two.clone()]).await;
    let run = runs.started().await;
    let context = &runs.fixture.context;
    let add = |policy: &VerifiedPolicy| {
        let file = ("the file x".to_owned(), vec![policy.policy_ref()]);
        drive(AddRulesOperation::new(&run, vec![file]), context)
    };
    let (first, second) = tokio::join!(add(&one), add(&two));
    let both = vec![one.policy_ref(), two.policy_ref()];
    let (first, second) = (first.unwrap(), second.unwrap());
    assert!(first == both || second == both, "{first:?} {second:?}");
    assert_eq!(add(&one).await.unwrap(), both);

    let changes = vec![RunChange::Rules(vec![one.policy_ref()])];
    let mut change = ChangeRunOperation::new(run.run_id, changes);
    let row = read_value(
        &context.storage_handle,
        WORKFLOW_RUN_KEYSPACE,
        run.run_id.to_bytes().to_vec(),
    );
    use aruna_core::calls::{IoResult, Next};
    use aruna_core::operation::Operation;
    change.first().unwrap();
    let known = change.next(IoResult::Values(vec![row.await])).unwrap();
    assert!(matches!(known, Next::Done(_)), "{known:?}");
}

/// Answers one call of the coordinator of a run, which holds the run as it was at its start.
async fn ask(
    runs: &Runs,
    context: &DriverContext,
    run: &WorkflowRunRecord,
    request: HostRpcRequest,
) -> HostRpcResult {
    let call = AnswerCallOperation::new(run.clone(), runs.call_node(), 1, request);
    drive(call, context).await.unwrap()
}

/// Stores a text in `bucket` as a run does, and answers where.
async fn upload(
    context: &DriverContext,
    run: &WorkflowRunRecord,
    (bucket, key): (&str, &str),
) -> Target {
    let target = Target {
        bucket: bucket.into(),
        key: key.into(),
        version: None,
        owned: false,
        node: None,
    };
    let body = WriteBody::Bytes(b"some text".to_vec());
    let (writer, routing) = ((run.clone(), run.node_id), NodeRouting::default());
    let write = WriteObjectOperation::new(writer, routing, target, body);
    let HostRpcResult::UploadAck { receipt, .. } = drive(write, context).await.unwrap() else {
        panic!("the text is stored");
    };
    resolve(run, &receipt.unwrap().address).unwrap()
}

/// The storage rules that the stored version of a file carries.
async fn stored_rules(context: &DriverContext, file: &Target) -> Vec<PlacementPolicyRef> {
    let row = VersionKey::new(&file.bucket, &file.key, file.version.unwrap());
    let (storage, row) = (&context.storage_handle, row.to_bytes().unwrap());
    let stored = read_value(storage, BLOB_VERSIONS_KEYSPACE, row).await;
    BlobVersion::from_bytes(&stored.unwrap())
        .unwrap()
        .placement_policies
}

/// The storage rules that the stored run holds.
async fn held(context: &DriverContext, run: &WorkflowRunRecord) -> Vec<PlacementPolicyRef> {
    let row = run_key(run.run_id).to_vec();
    let stored = read_value(&context.storage_handle, WORKFLOW_RUN_KEYSPACE, row).await;
    let run = WorkflowRunRecord::from_bytes(&stored.unwrap()).unwrap();
    run.storage_rules
}

/// Runs with a bucket `strict` whose files carry a rule, and one such file in it.
async fn strict(runs: &Runs, context: &DriverContext) -> (PlacementPolicyRef, String) {
    let rule = residency(41, HERE);
    govern(runs, HERE, std::slice::from_ref(&rule)).await;
    let (group, owner) = (runs.fixture.group_a, runs.fixture.alice.user_id);
    let rules = vec![rule.policy_ref()];
    seed_bucket(context, "strict", group, owner, rules.clone()).await;
    let writer = runs.started().await;
    let file = upload(context, &writer, ("strict", "sheet.csv")).await;
    assert_eq!(stored_rules(context, &file).await, rules);
    assert_eq!(held(context, &writer).await, Vec::new());
    let address = address_of(&file.bucket, &file.key, file.version);
    (rule.policy_ref(), address)
}

// A text that has nothing to do with a file carries its rule once the run has read or copied the
// file, while looking at the file or its folder adds nothing. A run without rules writes as before.
#[tokio::test]
async fn reads_add_rules() {
    let runs = runs().await;
    let root = tempfile::tempdir().unwrap();
    let context = &with_blob(&runs.fixture.context, root.path()).await;
    let (rule, file) = strict(&runs, context).await;

    let run = runs.started().await;
    let folder = "aruna://strict/".to_owned();
    let list = HostRpcRequest::StorageList { address: folder };
    let listed = ask(&runs, context, &run, list).await;
    assert!(matches!(&listed, HostRpcResult::StorageList { entries } if entries.len() == 1));
    let address = file.clone();
    let stat = ask(
        &runs,
        context,
        &run,
        HostRpcRequest::StorageStat { address },
    )
    .await;
    assert!(matches!(
        stat,
        HostRpcResult::StorageStat { entry: Some(_) }
    ));
    assert_eq!(held(context, &run).await, Vec::new());
    let before = upload(context, &run, ("results", "before.txt")).await;
    assert_eq!(stored_rules(context, &before).await, Vec::new());

    let address = file.clone();
    let read = HostRpcRequest::StorageDownload { address, offset: 0 };
    let read = ask(&runs, context, &run, read).await;
    let text = b"some text".to_vec();
    assert!(matches!(read, HostRpcResult::StorageChunk { bytes, .. } if bytes == text));
    assert_eq!(held(context, &run).await, vec![rule]);
    let after = upload(context, &run, ("results", "after.txt")).await;
    assert_eq!(stored_rules(context, &after).await, vec![rule]);

    let run = runs.started().await;
    let deliver = HostRpcRequest::DeliverOutput {
        source_ref: file,
        target_path: "sheet.csv".into(),
        create_only: false,
    };
    let copied = ask(&runs, context, &run, deliver).await;
    let HostRpcResult::Delivered { location } = copied else {
        panic!("the file is copied: {copied:?}");
    };
    let copied = resolve(&run, &location).unwrap();
    assert_eq!(stored_rules(context, &copied).await, vec![rule]);
    let text = upload(context, &run, ("results", "copied.txt")).await;
    assert_eq!(stored_rules(context, &text).await, vec![rule]);
}

// A file whose rule leaves this node out gives no byte to a going run, neither read nor copied,
// and the coordinator gets the reason with the file, the rule and the node.
#[tokio::test]
async fn refuses_later_read() {
    let runs = runs().await;
    let root = tempfile::tempdir().unwrap();
    let context = &with_blob(&runs.fixture.context, root.path()).await;
    let (rule, file) = strict(&runs, context).await;
    govern(&runs, ELSEWHERE, &[]).await;

    let run = runs.started().await;
    let read = HostRpcRequest::StorageDownload {
        address: file.clone(),
        offset: 0,
    };
    let copy = HostRpcRequest::DeliverOutput {
        source_ref: file,
        target_path: "sheet.csv".into(),
        create_only: false,
    };
    for request in [read, copy] {
        let answer = ask(&runs, context, &run, request).await;
        let HostRpcResult::Failed(ContractError::Denied { message }) = answer else {
            panic!("the file is refused: {answer:?}");
        };
        let (rule, node) = (rule.policy_id.to_string(), run.node_id.to_string());
        for part in ["strict/sheet.csv", &rule, &node] {
            assert!(message.contains(part), "{part} is missing in: {message}");
        }
    }
    assert_eq!(held(context, &run).await, Vec::new());
}

/// Writes a link to a stored file of this node as `auth`, and answers its address.
async fn write_link(
    context: &DriverContext,
    auth: &AuthContext,
    (bucket, key, group_id): (&str, &str, Ulid),
    source: &Target,
    local: NodeId,
) -> (String, Ulid) {
    let caller = LinkCaller {
        auth: auth.clone(),
        credential: (String::new(), group_id, 0),
        session_narrows: false,
    };
    let source = LinkSource {
        node_id: local,
        bucket: source.bucket.clone(),
        key: source.key.clone(),
        version: source.version,
    };
    let node = LinkNode { local, ids: None };
    let link = CreateLinkOperation::new(&caller, (bucket, key, group_id), node, source);
    let version = drive(link, context).await.unwrap();
    (address_of(bucket, key, None), version)
}

// A run reads and copies a link at its target, as its creator may read it there, and holds the
// rules of both. The answer names the version of the link, by which the next chunk is asked.
#[tokio::test]
async fn reads_through_link() {
    let runs = runs().await;
    let root = tempfile::tempdir().unwrap();
    let context = &with_blob(&runs.fixture.context, root.path()).await;
    let (alice, group) = (&runs.fixture.alice, runs.fixture.group_a);
    let (rule, file) = strict(&runs, context).await;
    let near = residency(45, HERE);
    govern(&runs, HERE, std::slice::from_ref(&near)).await;
    seed_bucket(
        context,
        "links",
        group,
        alice.user_id,
        vec![near.policy_ref()],
    )
    .await;
    let run = runs.started().await;
    let (file, local) = (resolve(&run, &file).unwrap(), run.node_id);
    let (link, version) =
        write_link(context, alice, ("links", "sheet.csv", group), &file, local).await;
    let both = vec![rule, near.policy_ref()];

    let pinned = format!("{link}?version={version}");
    let text = b"some text".to_vec();
    for (address, offset) in [(link.clone(), 0), (pinned, 5)] {
        let read = HostRpcRequest::StorageDownload { address, offset };
        let chunk = HostRpcResult::StorageChunk {
            bytes: text[offset as usize..].to_vec(),
            eof: true,
            version: Some(version.to_string()),
        };
        assert_eq!(ask(&runs, context, &run, read).await, chunk);
    }
    assert_eq!(held(context, &run).await, both);

    let run = runs.started().await;
    let copy = |source_ref: &str| HostRpcRequest::DeliverOutput {
        source_ref: source_ref.into(),
        target_path: "sheet.csv".into(),
        create_only: false,
    };
    let copied = ask(&runs, context, &run, copy(&link)).await;
    let HostRpcResult::Delivered { location } = copied else {
        panic!("the target is copied: {copied:?}");
    };
    let copied = resolve(&run, &location).unwrap();
    assert_eq!(stored_rules(context, &copied).await, both);

    // Bob may link to a file of another group, which the creator of the run still cannot read.
    let (bob, other) = (&runs.fixture.bob, runs.fixture.group_b);
    seed_bucket(context, "secret", other, bob.user_id, Vec::new()).await;
    let secret = Ulid::from_bytes([5; 16]);
    seed_object(&runs, "secret", "plan.txt", secret).await;
    let secret = resolve(&run, &address_of("secret", "plan.txt", Some(secret))).unwrap();
    let (closed, _) = write_link(
        context,
        bob,
        ("results", "closed.txt", group),
        &secret,
        local,
    )
    .await;
    // A link to a link is followed once and then named as what it is.
    let first = resolve(&run, &format!("{link}?version={version}")).unwrap();
    let (twice, _) = write_link(
        context,
        alice,
        ("results", "twice.txt", group),
        &first,
        local,
    )
    .await;
    for (address, denied) in [(closed, true), (twice, false)] {
        let read = HostRpcRequest::StorageDownload {
            address: address.clone(),
            offset: 0,
        };
        for request in [read, copy(&address)] {
            let answer = ask(&runs, context, &run, request).await;
            let HostRpcResult::Failed(error) = answer else {
                panic!("{address} is refused: {answer:?}");
            };
            let refused = match denied {
                true => matches!(error, ContractError::Denied { .. }),
                false => matches!(error, ContractError::Unsupported { .. }),
            };
            assert!(refused, "{address}: {error:?}");
        }
    }
}
