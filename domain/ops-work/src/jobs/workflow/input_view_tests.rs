//! Tests the input view bucket: prefix paging, authorization, local copies and manifests.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::structs::storage::encryption::EncryptionMode;
use aruna_runner::driver::drive;
use ulid::Ulid;

fn entry(key: &str) -> ViewEntry {
    ViewEntry {
        key: key.to_string(),
        input: InputSelection {
            source: InputSource::S3 {
                bucket: "b".to_string(),
                key: key.to_string(),
                version_id: None,
            },
            source_node_id: None,
            dest_key: key.to_string(),
            mode: InputMode::Mount,
            container_path: Some(format!("/{key}")),
            name: None,
            description: None,
        },
        captured: CapturedInput {
            destination_key: key.to_string(),
            source_node_id: iroh::SecretKey::from_bytes(&[1; 32]).public(),
            version_id: Ulid::from_parts(1, 1),
            content: InputContent::Blake3([1; 32]),
            bytes: 1,
            policies: Vec::new(),
            source_group_id: Ulid::from_parts(2, 2),
            public: false,
            link: None,
            source_pin: None,
            database: None,
            releases: Vec::new(),
            releases_complete: false,
            grant: None,
            served_by: None,
        },
    }
}

fn entries() -> Vec<ViewEntry> {
    [
        "db/a.dmnd",
        "db/b.sqlite",
        "db/sub/c",
        "db/sub/d",
        "genome.fna",
    ]
    .into_iter()
    .map(entry)
    .collect()
}

fn keys(entries: &[ViewEntry], listing: &ViewListing) -> Vec<String> {
    listing
        .objects
        .iter()
        .map(|index| entries[*index].key.clone())
        .collect()
}

/// One page of `entries`, asking `shows` which ones the caller may see.
fn page(
    entries: &[ViewEntry],
    scope: (&str, Option<&str>),
    from: Option<ViewFrom>,
    max_keys: usize,
    mut shows: impl FnMut(&ViewEntry) -> bool,
) -> ViewListing {
    let mut lister = ViewLister::new(entries, scope, from, max_keys);
    while let Some(entry) = lister.candidate() {
        lister.answer(shows(entry));
    }
    lister.finish()
}

#[test]
fn pages_across_prefixes() {
    // One key per page walks every key and common prefix exactly once, in order.
    let entries = entries();
    let mut seen = Vec::new();
    let mut from: Option<ViewFrom> = None;
    loop {
        let listed = page(&entries, ("db/", Some("/")), from.take(), 1, |_| true);
        assert!(listed.objects.len() + listed.prefixes.len() <= 1);
        seen.extend(keys(&entries, &listed));
        seen.extend(listed.prefixes.clone());
        match listed.next {
            Some(next) => from = Some(next),
            None => break,
        }
    }
    assert_eq!(seen, ["db/a.dmnd", "db/b.sqlite", "db/sub/"]);
    let flat = page(&entries, ("", None), None, 2, |_| true);
    assert_eq!(keys(&entries, &flat), ["db/a.dmnd", "db/b.sqlite"]);
    let after = Some(ViewFrom::After("db/b.sqlite".to_string()));
    assert_eq!(flat.next, after);
    let rest = page(&entries, ("", None), after, 1000, |_| true);
    assert_eq!(
        keys(&entries, &rest),
        ["db/sub/c", "db/sub/d", "genome.fna"]
    );
    assert!(rest.next.is_none());
}

#[test]
fn groups_root_prefixes() {
    // At the root one prefix stands for all its keys, and a marker resumes after it.
    let entries = entries();
    let root = page(&entries, ("", Some("/")), None, 1000, |_| true);
    assert_eq!(root.prefixes, ["db/"]);
    assert_eq!(keys(&entries, &root), ["genome.fna"]);
    let first = page(&entries, ("", Some("/")), None, 1, |_| true);
    assert_eq!(first.prefixes, ["db/"]);
    assert_eq!(first.next, Some(ViewFrom::After("db/".to_string())));
    let second = page(&entries, ("", Some("/")), first.next, 1, |_| true);
    assert_eq!(keys(&entries, &second), ["genome.fna"]);
    assert!(second.next.is_none());
}

#[test]
fn denied_stays_unlisted() {
    // A denied entry is never a key, a prefix or a cursor, on any page.
    let entries = entries();
    let denied = ["db/b.sqlite", "db/sub/c", "db/sub/d"];
    let shows = |entry: &ViewEntry| !denied.contains(&entry.key.as_str());
    for (prefix, expected) in [("", vec!["db/", "genome.fna"]), ("db/", vec!["db/a.dmnd"])] {
        let mut seen = Vec::new();
        let mut from: Option<ViewFrom> = None;
        loop {
            let listed = page(&entries, (prefix, Some("/")), from.take(), 1, shows);
            seen.extend(keys(&entries, &listed));
            seen.extend(listed.prefixes.clone());
            let Some(next) = listed.next else { break };
            if let ViewFrom::After(next) = &next {
                assert!(!denied.iter().any(|key| next.starts_with(key)), "{next}");
            }
            from = Some(next);
        }
        assert_eq!(seen, expected);
    }
}

#[test]
fn authorizes_from_position() {
    // A page checks only entries after its position and stops at the first it can return;
    // past the scan budget of hidden entries it resumes from a hidden position.
    let entries = entries();
    let mut checked = Vec::new();
    let from = Some(ViewFrom::After("db/b.sqlite".to_string()));
    let listed = page(&entries, ("", None), from, 1, |entry| {
        checked.push(entry.key.clone());
        true
    });
    assert_eq!(keys(&entries, &listed), ["db/sub/c"]);
    assert_eq!(checked, ["db/sub/c"]);
    let many: Vec<ViewEntry> = (0..=SCAN_BUDGET)
        .map(|index| entry(&format!("h/{index:05}")))
        .chain([entry("z.txt")])
        .collect();
    let shows = |entry: &ViewEntry| entry.key == "z.txt";
    let first = page(&many, ("", Some("/")), None, 10, shows);
    assert!(first.objects.is_empty() && first.prefixes.is_empty());
    let Some(ViewFrom::Hidden { pending, .. }) = &first.next else {
        panic!("a hidden position: {:?}", first.next);
    };
    assert_eq!(pending.as_deref(), Some("h/"));
    let second = page(&many, ("", Some("/")), first.next, 10, shows);
    assert_eq!(keys(&many, &second), ["z.txt"]);
    assert!(second.prefixes.is_empty() && second.next.is_none());
}

#[test]
fn tokens_and_views() {
    // A token and a view bucket belong to one run only.
    let token = encode_token("in-a", "db/sub/");
    assert_eq!(decode_token("in-a", &token).as_deref(), Some("db/sub/"));
    assert_eq!(decode_token("in-b", &token), None);
    let job = JobId::from_bytes([3; 16]);
    let access = aruna_core::structs::execution::job::local::workspace_credential_id(job);
    assert_eq!(view_job(&access, &view_bucket(job)), Some(job));
    assert_eq!(view_job(&access, "in-other"), None);
    assert_eq!(view_job("AKIAOTHER", &view_bucket(job)), None);
}

fn encryption_row(mode: EncryptionMode) -> Option<aruna_core::types::Value> {
    let settings = BucketEncryption {
        mode,
        bucket_id: Some(Ulid::from_parts(3, 3)),
        key_generation: 1,
        ..Default::default()
    };
    Some(settings.to_bytes().unwrap().into())
}

fn in_bucket(mut entry: ViewEntry, bucket: &str) -> ViewEntry {
    let key = entry.key.clone();
    entry.input.source = InputSource::S3 {
        bucket: bucket.to_string(),
        key,
        version_id: None,
    };
    entry
}

#[test]
fn caches_local_copies() {
    let local = entry("a").captured.source_node_id;
    let mut remote = entry("remote");
    remote.captured.source_node_id = iroh::SecretKey::from_bytes(&[9; 32]).public();
    let mut reference = entry("reference");
    reference.captured.content = InputContent::Reference {
        etag: None,
        range_bound: true,
    };
    let sealed = in_bucket(entry("sealed"), "locked");
    let entries = vec![entry("a"), sealed, remote, reference, entry("b ")];

    // One read asks for the encryption of each candidate's bucket, in bucket order.
    let mut keys = CachedKeysOperation::new(entries.clone(), local);
    let rows = |bucket: &str| {
        (
            BUCKET_ENCRYPTION_KEYSPACE,
            Key::from(bucket.as_bytes().to_vec()),
        )
    };
    assert_eq!(
        keys.first(),
        Ok(Next::Call(IoCall::Read(vec![rows("b"), rows("locked")])))
    );
    let answer = IoResult::Values(vec![None, encryption_row(EncryptionMode::NodeManaged)]);
    let cached = BTreeSet::from(["a".to_string()]);
    assert_eq!(keys.next(answer), Ok(Next::Done(cached.clone())));

    let manifest: serde_json::Value =
        serde_json::from_slice(&cache_manifest(&entries, &cached)).unwrap();
    let file = serde_json::json!({
        "path":"a","source":"a","blake3":hex::encode([1; 32]),"size":1
    });
    assert_eq!(manifest, serde_json::json!({"version":1,"files":[file]}));
    assert!(names_manifest(&entries, CACHE_MANIFEST_KEY));
    assert!(!names_manifest(&entries, "a"));
}

// An input at the manifest key turns the cache off and is read as that input.
#[test]
fn manifest_key_disables() {
    let local = entry("a").captured.source_node_id;
    let taken = vec![entry("a"), entry(CACHE_MANIFEST_KEY)];
    let mut keys = CachedKeysOperation::new(taken.clone(), local);
    assert_eq!(keys.first(), Ok(Next::Done(BTreeSet::new())));
    assert!(!names_manifest(&taken, CACHE_MANIFEST_KEY));
}

// Nothing that could be cached asks for no row at all.
#[test]
fn empty_candidates_skip() {
    let other = iroh::SecretKey::from_bytes(&[9; 32]).public();
    let mut keys = CachedKeysOperation::new(vec![entry("a")], other);
    assert_eq!(keys.first(), Ok(Next::Done(BTreeSet::new())));
}

// A row that does not decode leaves the cache undecided.
#[test]
fn bad_row_unavailable() {
    let local = entry("a").captured.source_node_id;
    let mut keys = CachedKeysOperation::new(vec![entry("a")], local);
    keys.first().unwrap();
    let row = IoResult::Values(vec![Some(vec![0xff; 3].into())]);
    assert!(matches!(keys.next(row), Err(ViewError::Unavailable(_))));
}

fn manifest_operation(entries: Vec<ViewEntry>) -> ReadManifestOperation {
    let local = entries[0].captured.source_node_id;
    let auth = AuthContext {
        user_id: Default::default(),
        realm_id: RealmId::from_bytes([1; 32]),
        path_restrictions: None,
        session: None,
    };
    ReadManifestOperation::new(auth, entries, local)
}

fn cached_answer(keys: &[&str]) -> IoResult {
    let keys: BTreeSet<String> = keys.iter().map(|key| key.to_string()).collect();
    IoResult::Child(ChildOutcome::new(Ok::<_, ViewError>(keys)))
}

fn read_answer(result: Result<GroupId, SourceReadError>) -> IoResult {
    IoResult::Child(ChildOutcome::new(result))
}

// Every cached entry is checked, in order, before the list is built.
#[test]
fn manifest_checks_entries() {
    let entries = vec![entry("a"), entry("skipped"), entry("c")];
    let mut manifest = manifest_operation(entries.clone());
    assert!(matches!(manifest.first(), Ok(Next::Call(IoCall::Child(_)))));
    let first = manifest.next(cached_answer(&["a", "c"]));
    assert!(matches!(first, Ok(Next::Call(IoCall::Child(_)))));
    let group = Ulid::from_parts(2, 2);
    let second = manifest.next(read_answer(Ok(group)));
    assert!(matches!(second, Ok(Next::Call(IoCall::Child(_)))));
    let cached = BTreeSet::from(["a".to_string(), "c".to_string()]);
    assert_eq!(
        manifest.next(read_answer(Ok(group))),
        Ok(Next::Done(Some(cache_manifest(&entries, &cached))))
    );
}

// A run that caches nothing has no list and checks nothing.
#[test]
fn empty_manifest_none() {
    let mut manifest = manifest_operation(vec![entry("a")]);
    manifest.first().unwrap();
    assert_eq!(manifest.next(cached_answer(&[])), Ok(Next::Done(None)));
}

// A denied entry refuses the whole list.
#[test]
fn manifest_denied_fails() {
    let mut manifest = manifest_operation(vec![entry("a")]);
    manifest.first().unwrap();
    manifest.next(cached_answer(&["a"])).unwrap();
    assert_eq!(
        manifest.next(read_answer(Err(SourceReadError::Denied))),
        Err(ViewError::Denied)
    );
}

#[tokio::test]
async fn manifest_needs_reads() {
    // A rule that denies only GetObject keeps an input out of the file list.
    use aruna_core::effects::StorageEffect;
    use aruna_core::keyspaces::S3_BUCKET_KEYSPACE;
    use aruna_core::request_policy::{PolicyKind, RequestPolicy};
    use aruna_core::structs::storage::blob::BucketInfo;
    use aruna_core::structs::storage::format::Compression;

    let (_directory, storage) = aruna_test_harness::s3::test_storage();
    let context = aruna_runner::testing::test_context(storage);
    let realm_id = aruna_core::structs::identity::realm::RealmId::from_bytes([1; 32]);
    let group_id = Ulid::from_parts(2, 2);
    let local = entry("a").captured.source_node_id;
    let policy = RequestPolicy {
        policy_id: Ulid::from_parts(3, 3),
        name: "no-object-reads".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: "operation == 's3.GetObject' && path.endsWith('/blocked')".to_string(),
        enabled: true,
    };
    let scope = (realm_id, group_id, local);
    let owner =
        aruna_runner::testing::seed_open_access(&context, scope, "none/**", None, vec![policy])
            .await;
    let info = BucketInfo {
        group_id,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let effect = StorageEffect::Write {
        key_space: S3_BUCKET_KEYSPACE,
        key: b"b".to_vec().into(),
        value: info.to_bytes().unwrap().into(),
        txn_id: None,
    };
    context.storage_handle.send_storage_effect(effect).await;

    let manifest = |entries| ReadManifestOperation::new(owner.clone(), entries, local);
    let open = drive(manifest(vec![entry("a")]), &context).await;
    assert!(open.unwrap().is_some());
    let blocked = vec![entry("a"), entry("blocked")];
    let head = drive(
        SourceReadOperation::of_object(&owner, local, ("b", "blocked"), HEAD_OPERATION),
        &context,
    );
    assert!(head.await.is_ok());
    let denied = drive(manifest(blocked), &context).await;
    assert_eq!(denied, Err(ViewError::Denied));
}

#[test]
fn mounts_bound_reads() {
    // Only a mounted input whose ranges bind its version enters the view.
    let mut bound = entry("a");
    assert!(mounted(&bound.input, &bound.captured));
    bound.captured.content = InputContent::Reference {
        etag: None,
        range_bound: false,
    };
    assert!(!mounted(&bound.input, &bound.captured));
    let mut staged = entry("b");
    staged.input.mode = InputMode::Snapshot;
    assert!(!mounted(&staged.input, &staged.captured));
}

fn viewer() -> AuthContext {
    AuthContext {
        user_id: Default::default(),
        realm_id: RealmId([1; 32]),
        path_restrictions: None,
        session: None,
    }
}

fn holder_node() -> NodeId {
    entry("a").captured.source_node_id
}

fn other_node() -> NodeId {
    iroh::SecretKey::from_bytes(&[2; 32]).public()
}

fn source_group() -> GroupId {
    Ulid::from_parts(2, 2)
}

fn entry_reply<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn source_read(operation: &'static str) -> IoCall {
    let object = ("b", "a");
    let read = SourceReadOperation::of_object(&viewer(), holder_node(), object, operation);
    IoCall::child(read)
}

// A head of a local entry only checks the creator may still read it.
#[test]
fn local_head_authorizes() {
    let mut head = ViewEntryOperation::head(viewer(), entry("a"), holder_node());
    assert_eq!(head.first(), Ok(Next::Call(source_read(HEAD_OPERATION))));
    let allowed = entry_reply(Ok::<_, SourceReadError>(source_group()));
    assert_eq!(head.next(allowed), Ok(Next::Done(None)));
}

// A local read fetches the captured version, with an end-exclusive range made inclusive.
#[test]
fn local_read_fetches() {
    let mut read = ViewEntryOperation::read(viewer(), entry("a"), holder_node(), Some(2..5));
    assert_eq!(read.first(), Ok(Next::Call(source_read(READ_OPERATION))));
    let get = GetObjectOperation::new(GetObjectInput {
        bucket: "b".to_string(),
        key: "a".to_string(),
        version_id: Some(Ulid::from_parts(1, 1)),
        range: Some(ObjectRangeRequest::StartEnd { start: 2, end: 4 }),
        group_id: source_group(),
        user_identity: viewer().user_id,
        realm_id: viewer().realm_id,
        node_id: holder_node(),
    });
    let allowed = entry_reply(Ok::<_, SourceReadError>(source_group()));
    assert_eq!(read.next(allowed), Ok(Next::Call(IoCall::child(get))));
    let failed = entry_reply(Err::<GetObjectResult, _>(GetObjectError::NoSuchKey));
    let message = GetObjectError::NoSuchKey.to_string();
    assert_eq!(read.next(failed), Err(ViewError::Unavailable(message)));
}

// A refused source keeps its meaning for the S3 caller.
#[test]
fn refused_source_mapped() {
    let cases = [
        (SourceReadError::Denied, ViewError::Denied),
        (SourceReadError::NotFound, ViewError::NotFound),
    ];
    for (error, expected) in cases {
        let mut read = ViewEntryOperation::read(viewer(), entry("a"), holder_node(), None);
        read.first().unwrap();
        let refused = entry_reply(Err::<GroupId, _>(error));
        assert_eq!(read.next(refused), Err(expected));
    }
}

// An entry on another node is read from its holder at the exact hash and version.
#[test]
fn remote_entry_managed() {
    let mut head = ViewEntryOperation::head(viewer(), entry("a"), other_node());
    let request = head.managed_request([1; 32]);
    assert!(request.metadata_only);
    let read = ManagedReadOperation::new(holder_node(), request);
    assert_eq!(head.first(), Ok(Next::Call(IoCall::child(read))));
    let denied = BaoReadError::Refused(BaoReadRefusal::ReadDenied);
    let refused = entry_reply(Err::<BaoReadOutput, _>(denied));
    assert_eq!(head.next(refused), Err(ViewError::Denied));
}

// A reference on another node without a grant cannot be read.
#[test]
fn ungranted_reference_denied() {
    let mut reference = entry("a");
    reference.captured.content = InputContent::Reference {
        etag: None,
        range_bound: false,
    };
    let mut read = ViewEntryOperation::read(viewer(), reference, other_node(), None);
    assert_eq!(read.first(), Err(ViewError::Denied));
}

// A missing version, a lock and a needed key stay typed and are never read elsewhere.
#[test]
fn read_errors_typed() {
    let locked = BucketKeyError::Locked(Ulid::from_parts(3, 3));
    let cases = [
        (GetObjectError::NoSuchVersion, ViewError::MissingVersion),
        (
            GetObjectError::Abe(AbeError::Missing),
            ViewError::MissingVersion,
        ),
        (
            GetObjectError::ConversionError(locked.into()),
            ViewError::Locked,
        ),
        (GetObjectError::Abe(AbeError::Pending), ViewError::Locked),
        (
            GetObjectError::Abe(AbeError::Required),
            ViewError::KeyRequired,
        ),
    ];
    for (error, expected) in cases {
        let mut read = ViewEntryOperation::read(viewer(), entry("a"), holder_node(), None);
        read.first().unwrap();
        read.next(entry_reply(Ok::<_, SourceReadError>(source_group())))
            .unwrap();
        let failed = entry_reply(Err::<GetObjectResult, _>(error));
        assert_eq!(read.next(failed), Err(expected));
    }
}

// Only a stored copy on this node is admitted; a remote or reference entry is refused.
#[test]
fn local_only_admits() {
    let local = |entry| ViewEntryOperation::read(viewer(), entry, holder_node(), None);
    assert!(local(entry("a")).local_only().is_some());
    let head = ViewEntryOperation::head(viewer(), entry("a"), holder_node());
    assert!(head.local_only().is_some());
    let mut remote = entry("a");
    remote.captured.source_node_id = other_node();
    assert!(!local_materialized(&remote, holder_node()));
    assert!(local(remote).local_only().is_none());
    let mut reference = entry("a");
    reference.captured.content = InputContent::Reference {
        etag: None,
        range_bound: true,
    };
    assert!(!local_materialized(&reference, holder_node()));
    assert!(local(reference).local_only().is_none());
}

#[test]
fn show_node_locality() {
    // LocalOnly skips remote copies and keeps searching a directory for a local match.
    let mut remote = entry("dir/a");
    remote.captured.source_node_id = other_node();
    let local = entry("dir/b");
    let list = vec![remote, local.clone()];
    let tree = JobTree::build(&tree_entries(&list)).unwrap();
    let dir = tree
        .lookup(aruna_ops_data::vfs::path::JOB_ROOT, "dir")
        .unwrap();
    let mut op =
        ShowNodeOperation::node(viewer(), &list, dir, holder_node(), ViewLocality::LocalOnly);
    let expected = ViewEntryOperation::head(viewer(), local, holder_node());
    assert_eq!(op.first(), Ok(Next::Call(IoCall::child(expected))));
    let ok = entry_reply(Ok::<Option<ByteStream>, ViewError>(None));
    assert_eq!(op.next(ok), Ok(Next::Done(true)));

    let mut hidden =
        ShowNodeOperation::entry(viewer(), entry("a"), other_node(), ViewLocality::LocalOnly);
    assert_eq!(hidden.first(), Ok(Next::Done(false)));

    let mut remote_any =
        ShowNodeOperation::entry(viewer(), entry("a"), other_node(), ViewLocality::AnyNode);
    assert!(matches!(
        remote_any.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let denied = entry_reply(Err::<Option<ByteStream>, _>(ViewError::Denied));
    assert_eq!(remote_any.next(denied), Ok(Next::Done(false)));
}

#[test]
fn load_view_checks() {
    let mut load = LoadViewOperation::new(JobId::from_bytes([1; 16]), None).with_tree();
    assert!(matches!(load.first(), Ok(Next::Call(IoCall::Child(_)))));
    let missing = entry_reply(Ok::<Option<JobRecord>, JobMutationError>(None));
    assert_eq!(load.next(missing), Err(ViewError::NotFound));
}

// A mounted read uses the session the run's record captured: a rule that requires a portal
// session admits it, and refuses a run without a session, as ordinary staging does.
#[tokio::test]
async fn mounted_reads_session() {
    use aruna_core::request_policy::{PolicyKind, RequestPolicy};
    use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
    use aruna_runner::testing::{seed_bucket, seed_open_access, test_context};
    use aruna_storage::storage::memory::MemoryStorage;

    let context = test_context(MemoryStorage::open());
    let policy = RequestPolicy {
        policy_id: Ulid::from_parts(3, 3),
        name: "portal-reads".to_string(),
        kind: PolicyKind::Require,
        when: None,
        expression: "request.session.kind == 'portal'".to_string(),
        enabled: true,
    };
    let realm = viewer().realm_id;
    let seeded = (realm, source_group(), holder_node());
    let owner = seed_open_access(&context, seeded, "none/**", None, vec![policy]).await;
    seed_bucket(&context, "b", source_group(), owner.user_id, Vec::new()).await;
    let session = SessionRef {
        sid: "portal-session".to_string(),
        kind: SessionKind::Portal,
        name: None,
        via: None,
    };
    for (kept, verdict) in [(Some(session), Ok(None)), (None, Err(ViewError::Denied))] {
        let mut spec = super::super::fixtures::spec();
        spec.inputs = vec![entry("a").input];
        let mut record = super::super::fixtures::record();
        record.payload = JobPayload::Execution(spec);
        record.captured_inputs = vec![entry("a").captured];
        record.created_by = owner.user_id;
        record.session = kept.clone();
        let mut load = LoadViewOperation::new(record.job_id, Some(realm));
        load.first().unwrap();
        let loaded = entry_reply(Ok::<_, JobMutationError>(Some(record)));
        let Ok(Next::Done(view)) = load.next(loaded) else {
            panic!("the view of a running job loads");
        };
        assert_eq!(view.creator.session, kept);
        assert_eq!(view.entries, [entry("a")]);
        let head = ViewEntryOperation::head(view.creator, entry("a"), holder_node());
        assert_eq!(drive(head, &context).await, verdict);
    }
}
