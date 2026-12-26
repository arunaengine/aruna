//! Tests ARC history reads: comparisons, conflicts, tags, cursors, branches and diffs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::testing::{
    self, asks_child, asks_store, auth, child, dataset, git_node, projection, ran,
};
use super::*;
use aruna_blob::git::GitStore;
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::git::{GitAnswer, GitCall};

#[test]
fn trailers_need_record() {
    let commit = CommitInfo {
        commit: "a".repeat(40),
        parents: Vec::new(),
        author_name: "Aruna".into(),
        author_email: "git@aruna.local".into(),
        committer_email: "git@aruna.local".into(),
        authored_at_s: 0,
        message: "Edit\n\nAruna-User: someone".into(),
        signed: true,
    };
    let mut state = GitState::default();
    assert_eq!(version(commit.clone(), &state, &[]).user_id, None);
    state.made.insert("a".repeat(40));
    assert_eq!(
        version(commit.clone(), &state, &[]).user_id.as_deref(),
        Some("someone")
    );
    let injected = format!(
        "{}\n\nAruna-User: someone",
        plain("Edit\nAruna-Revision: 01M")
    );
    let commit = CommitInfo {
        message: injected,
        ..commit
    };
    assert_eq!(version(commit, &state, &[]).metadata_event_id, None);
}

async fn git(path: &std::path::Path, args: &[&str]) -> String {
    let output = tokio::process::Command::new("git")
        .current_dir(path)
        .args(["-c", "user.name=Ada", "-c", "user.email=ada@example.org"])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .await
        .expect("git runs");
    String::from_utf8(output.stdout)
        .expect("utf-8")
        .trim()
        .to_string()
}

fn metadata(measured: &[&str]) -> Value {
    serde_json::json!({"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": [
        {"@id": "ro-crate-metadata.json", "@type": "CreativeWork", "about": {"@id": "./"},
            "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"}},
        {"@id": "./", "@type": "Dataset", "name": "Liver", "description": "Liver runs",
            "datePublished": "2026-09-28", "variableMeasured": measured,
            "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}}]})
}

/// Commits `file` holding `value` and returns the commit.
async fn commit(path: &std::path::Path, file: &str, value: &Value) -> String {
    tokio::fs::write(path.join(file), value.to_string())
        .await
        .expect("write");
    git(path, &["add", "-A"]).await;
    git(path, &["commit", "-q", "-m", "Edit"]).await;
    git(path, &["rev-parse", "HEAD"]).await
}

/// Answers the store calls of a graph read from a real store.
async fn run_graph(store: &GitStore, mut read: GraphOperation) -> Option<Value> {
    let mut next = read.first().expect("first call");
    loop {
        let call = match next {
            Next::Done(value) => return value,
            Next::Call(IoCall::Effect(effect)) => *effect,
            other => panic!("unexpected step: {other:?}"),
        };
        let Effect::Git(call) = call else {
            panic!("a store call");
        };
        let GitCall::Run { effect, actor } = *call else {
            panic!("a store effect");
        };
        let answer = match store.execute(effect, actor).await {
            Ok(event) => GitAnswer::Ran(event),
            Err(error) => GitAnswer::Failed(error.to_string()),
        };
        let event = Event::Git(Box::new(answer));
        next = read
            .next(IoResult::Event(Box::new(event)))
            .expect("next call");
    }
}

#[tokio::test]
async fn compares_full_graph() {
    // ARC snapshots keep the full graph in `aruna-metadata.json`, plain ones in the crate.
    for file in [ARUNA_FILE, aruna_core::repo_layout::CRATE_FILE] {
        let root = tempfile::tempdir().expect("directory");
        let id = Ulid::from(9);
        let path = root.path().join(format!("{id}.git"));
        tokio::fs::create_dir(&path).await.expect("folder");
        git(&path, &["init", "-q", "--initial-branch=main"]).await;
        let before = commit(&path, file, &metadata(&["depth"])).await;
        let after = commit(&path, file, &metadata(&["depth", "stuff"])).await;
        let store = GitStore::new(root.path().to_path_buf(), "helper".into());
        let auth = super::super::project::author(aruna_core::user::id::UserId::nil(
            aruna_core::structs::identity::realm::RealmId([1; 32]),
        ));
        let before = run_graph(&store, graph(&auth, id, &before)).await;
        let after = run_graph(&store, graph(&auth, id, &after)).await;
        let (before, after) = (before.expect("before"), after.expect("after"));
        let changes = entity_changes(&before, &after);
        assert_eq!(changes.len(), 1, "{file}");
        assert_eq!(changes[0].id, "./");
        assert_eq!(changes[0].properties[0].name, "variableMeasured");
        assert_eq!(changes[0].properties[0].after.len(), 2);
    }
}

#[test]
fn compares_stored_paths() {
    let stored = serde_json::json!({"@graph": [{"@id": "https://w3id.org/aruna/data/ab",
        "@type": "File", "name": "a.csv", "contentUrl": "s3://b/doc/data/a.csv",
        "localPath": "data/a.csv"}]});
    let plain = serde_json::json!({"@graph": [{"@id": "data/a.csv", "@type": "File",
        "name": "a.csv"}]});
    let mut copied = stored.clone();
    let paths = BTreeMap::from([(
        "https://w3id.org/aruna/data/ab".to_string(),
        "data/a.csv".to_string(),
    )]);
    git_copy(&mut copied, &paths);
    assert!(entity_changes(&plain, &copied).is_empty());
}

#[test]
fn copies_full_term() {
    // A crate without an own context term exports the path under its full IRI.
    let id = "https://w3id.org/aruna/data/ab";
    let stored = serde_json::json!({"@graph": [{"@id": id, "@type": "File",
        "https://w3id.org/ro/terms#localPath": "data/a.csv"}]});
    assert_eq!(copied(stored)["@graph"][0]["@id"], "data/a.csv");
}

#[test]
fn conflict_names() {
    let id = Ulid::from(7);
    let name = format!("refs/conflicts/heads/draft/x/{id}");
    let parsed = parse_conflict(&name, "abc");
    assert_eq!(
        parsed,
        Some(Conflict {
            id: conflict_id(&name),
            branch: Some("draft/x".into()),
            tag: None,
            version: "abc".into(),
        })
    );
    let tag = parse_conflict(&format!("refs/conflicts/tags/v1/{id}"), "abc").expect("tag");
    assert_ne!(tag.id, conflict_id(&name));
    assert_eq!((tag.branch, tag.tag), (None, Some("v1".into())));
    assert_eq!(parse_conflict("refs/conflicts/tags/v1/x", "abc"), None);
    assert_eq!(parse_conflict("refs/conflicts/notes/x/y", "abc"), None);
}

fn id() -> Ulid {
    dataset().document_id
}

fn opened_repo() -> IoResult {
    let repository = aruna_core::git::GitRepository {
        document_id: id(),
        group_id: dataset().group_id,
        bucket: "bucket".to_string(),
    };
    child(Ok::<Repository, GitError>((dataset(), repository)))
}

fn projected(refs: &[(&str, &str)]) -> IoResult {
    child(Ok::<_, GitError>(projection(refs)))
}

fn no_tags() -> IoResult {
    child(Ok::<_, GitError>(Vec::<Named>::new()))
}

fn query(branch: &str) -> VersionQuery {
    VersionQuery {
        branch: branch.to_string(),
        limit: 1,
        ..VersionQuery::default()
    }
}

// Opening authorizes first and refreshes the repository the caller holds.
#[test]
fn open_refreshes() {
    let mut run = open(&git_node(), &auth(), id(), Permission::WRITE);
    assert!(asks_child(&run.first()));
    assert!(asks_child(&run.next(opened_repo())));
    let known = projection(&[]);
    let answer = run.next(child(Ok::<_, GitError>(known.clone())));
    assert_eq!(answer, Ok(Next::Done((dataset(), known))));
}

#[test]
fn read_views() {
    let mut run = read(&git_node(), &auth(), id());
    assert!(asks_child(&run.first()));
    assert!(asks_child(&run.next(opened_repo())));
    let known = projection(&[]);
    let viewed = child(Ok::<_, GitError>((known.clone(), true)));
    assert_eq!(run.next(viewed), Ok(Next::Done(known)));
}

// Tags keep their names, in ref order, with the commits they peel to.
#[test]
fn tags_peeled() {
    let known = projection(&[("refs/tags/v1", "tag"), ("refs/heads/main", "a")]);
    let mut run = peeled_tags(&auth(), id(), &known);
    assert!(asks_child(&run.first()));
    let answer = run.next(child(Ok::<_, GitError>(vec!["commit".to_string()])));
    let expected = vec![Named {
        name: "v1".to_string(),
        version: "commit".to_string(),
    }];
    assert_eq!(answer, Ok(Next::Done(expected)));
}

#[test]
fn missing_branch_reported() {
    let mut run = list(&git_node(), &auth(), id(), query("main"));
    assert!(asks_child(&run.first()));
    assert_eq!(run.next(projected(&[])), Err(GitError::BranchMissing));
}

#[test]
fn invalid_cursor_refused() {
    let cursor = VersionQuery {
        cursor: Some("no-separator".to_string()),
        ..query("main")
    };
    let mut run = list(&git_node(), &auth(), id(), cursor);
    run.first().unwrap();
    assert_eq!(run.next(projected(&[])), Err(GitError::Invalid));
}

// A cursor whose head is gone is the caller's error too.
#[test]
fn unknown_cursor_refused() {
    let cursor = VersionQuery {
        cursor: Some("gone.1".to_string()),
        ..query("main")
    };
    let mut run = list(&git_node(), &auth(), id(), cursor);
    run.first().unwrap();
    assert!(asks_child(&run.next(projected(&[]))));
    let missing = child(Err::<String, _>(GitError::NotFound));
    assert_eq!(run.next(missing), Err(GitError::Invalid));
}

// A full page names the next one, pinned to the head it started from.
#[test]
fn list_pages() {
    let mut run = list(&git_node(), &auth(), id(), query("main"));
    run.first().unwrap();
    let known = projected(&[("refs/heads/main", "a")]);
    assert!(asks_child(&run.next(known)));
    let logged = child(Ok::<_, GitError>(vec![
        testing::commit("a"),
        testing::commit("b"),
    ]));
    assert!(asks_child(&run.next(logged)));
    let Ok(Next::Done((versions, next))) = run.next(no_tags()) else {
        panic!("expected the page");
    };
    assert_eq!(versions.len(), 1);
    assert_eq!(next.as_deref(), Some("a.1"));
}

// A version is compared with its first parent.
#[test]
fn show_diffs_parent() {
    let mut run = show(&git_node(), &auth(), id(), "main");
    assert!(asks_child(&run.first()));
    assert!(asks_child(&run.next(projected(&[]))));
    let resolved = child(Ok::<_, GitError>("a".to_string()));
    assert!(asks_child(&run.next(resolved)));
    let empty = child(Ok::<_, GitError>(Vec::<CommitInfo>::new()));
    let mut missing = show(&git_node(), &auth(), id(), "main");
    missing.step = ShowStep::Log;
    assert_eq!(missing.next(empty), Err(GitError::NotFound));
    let logged = child(Ok::<_, GitError>(vec![testing::commit("a")]));
    assert!(asks_child(&run.next(logged)));
    let files = child(Ok::<_, GitError>(Vec::<FileChange>::new()));
    assert!(asks_child(&run.next(files)));
    let Ok(Next::Done((shown, _))) = run.next(no_tags()) else {
        panic!("expected the version");
    };
    assert_eq!(shown.commit.commit, "a");
}

// Without a start the comparison runs against an empty ARC; unreadable metadata stays open.
#[test]
fn compare_without_start() {
    let mut run = compare(&git_node(), &auth(), id(), None, "main");
    assert!(asks_child(&run.first()));
    assert!(asks_child(&run.next(projected(&[]))));
    let to = child(Ok::<_, GitError>("a".to_string()));
    assert!(asks_child(&run.next(to)));
    let files = child(Ok::<_, GitError>(Vec::<FileChange>::new()));
    assert!(asks_child(&run.next(files)));
    assert_eq!(run.step, CompareStep::After);
    let unread = child(Ok::<Option<Value>, GitError>(None));
    let expected = Comparison {
        from: None,
        to: "a".to_string(),
        entities: None,
        files: Vec::new(),
    };
    assert_eq!(run.next(unread), Ok(Next::Done(expected)));
}

#[test]
fn branches_list_heads() {
    let mut run = branches(&git_node(), &auth(), id());
    assert!(asks_child(&run.first()));
    assert!(asks_child(
        &run.next(projected(&[("refs/heads/main", "a")]))
    ));
    assert!(asks_child(&run.next(no_tags())));
    let infos = CommitMap::from([("a".to_string(), testing::commit("a"))]);
    let Ok(Next::Done(heads)) = run.next(child(Ok::<_, GitError>(infos))) else {
        panic!("expected the branches");
    };
    assert_eq!(heads[0].0, "main");
    assert_eq!(heads[0].1.branches, vec!["main".to_string()]);
}

// A head without its commit means the cache is not usable.
#[test]
fn missing_head_unavailable() {
    let mut run = branches(&git_node(), &auth(), id());
    run.first().unwrap();
    run.next(projected(&[("refs/heads/main", "a")])).unwrap();
    run.next(no_tags()).unwrap();
    let none = child(Ok::<_, GitError>(CommitMap::new()));
    assert_eq!(run.next(none), Err(GitError::Unavailable));
}

#[test]
fn tags_listed() {
    let mut run = tags(&git_node(), &auth(), id());
    assert!(asks_child(&run.first()));
    assert!(asks_child(&run.next(projected(&[]))));
    assert_eq!(run.next(no_tags()), Ok(Next::Done(Vec::new())));
}

fn changing(name: &str, target: Option<&str>, expected: Option<&str>) -> ChangeRefOperation {
    change_ref(
        &git_node(),
        &auth(),
        id(),
        name.to_string(),
        target,
        expected,
    )
}

fn opened_with(refs: &[(&str, &str)]) -> IoResult {
    child(Ok::<Opened, GitError>((dataset(), projection(refs))))
}

// Names are checked before the repository is touched.
#[test]
fn ref_names_checked() {
    assert_eq!(
        changing("bad name", None, None).first(),
        Err(GitError::Invalid)
    );
    let main = changing("refs/heads/main", None, None).first();
    assert!(matches!(main, Err(GitError::Refused(_))));
}

#[test]
fn existing_ref_refused() {
    let name = "refs/heads/draft";
    let mut run = changing(name, Some("main"), None);
    assert_eq!(run.hold_scope(), Some(HoldScope::GitRepository(id())));
    assert!(asks_child(&run.first()));
    assert_eq!(run.next(opened_with(&[(name, "a")])), Err(GitError::Exists));
}

// Git cannot keep `a` next to `a/b`.
#[test]
fn clashing_ref_refused() {
    let mut run = changing("refs/heads/a/b", Some("main"), None);
    run.first().unwrap();
    let answer = run.next(opened_with(&[("refs/heads/a", "c")]));
    assert!(matches!(answer, Err(GitError::Refused(_))));
}

#[test]
fn moved_ref_refused() {
    let name = "refs/heads/draft";
    let mut run = changing(name, None, Some("other"));
    run.first().unwrap();
    assert_eq!(run.next(opened_with(&[(name, "a")])), Err(GitError::Stale));
}

#[test]
fn missing_ref_reported() {
    let mut run = changing("refs/heads/draft", None, None);
    run.first().unwrap();
    assert_eq!(run.next(opened_with(&[])), Err(GitError::NotFound));
}

// A tag may be named by the commit it points to.
#[test]
fn tag_matches_commit() {
    let name = "refs/tags/v1";
    let mut run = changing(name, None, Some("commit"));
    run.first().unwrap();
    assert!(asks_child(&run.next(opened_with(&[(name, "tag")]))));
    assert_eq!(run.step, RefStep::Peeled);
    let peeled = child(Ok::<_, GitError>("commit".to_string()));
    assert!(asks_child(&run.next(peeled)));
    assert_eq!(run.step, RefStep::Record);
}

// A new ref starts at its resolved target and is answered once recorded.
#[test]
fn new_ref_recorded() {
    let name = "refs/heads/draft";
    let mut run = changing(name, Some("main"), None);
    run.first().unwrap();
    assert!(asks_child(&run.next(opened_with(&[]))));
    let target = child(Ok::<_, GitError>("a".to_string()));
    assert!(asks_child(&run.next(target)));
    let change = aruna_core::git::GitChange::Unlock { id: Ulid::from(9) };
    let recorded = child(Ok::<_, GitError>(testing::record(1, change)));
    let expected = Named {
        name: name.to_string(),
        version: "a".to_string(),
    };
    assert_eq!(run.next(recorded), Ok(Next::Done(expected)));
}

#[test]
fn conflicts_list_versions() {
    let kept = Ulid::from(7);
    let name = format!("refs/conflicts/heads/draft/{kept}");
    let mut run = conflicts(&git_node(), &auth(), id());
    assert!(asks_child(&run.first()));
    assert!(asks_child(&run.next(projected(&[(&name, "tag")]))));
    assert!(asks_child(&run.next(no_tags())));
    let peeled = child(Ok::<_, GitError>(vec!["a".to_string()]));
    assert!(asks_child(&run.next(peeled)));
    let infos = CommitMap::from([("a".to_string(), testing::commit("a"))]);
    let Ok(Next::Done(found)) = run.next(child(Ok::<_, GitError>(infos))) else {
        panic!("expected the conflicts");
    };
    assert_eq!(found[0].0.id, conflict_id(&name));
}

#[test]
fn conflict_ref_found() {
    let kept = Ulid::from(7);
    let name = format!("refs/conflicts/tags/v1/{kept}");
    let mut run = conflict_ref(&git_node(), &auth(), id(), kept);
    assert!(asks_child(&run.first()));
    let answer = run.next(projected(&[(&name, "a")]));
    assert_eq!(answer, Ok(Next::Done(name)));
    let mut unknown = conflict_ref(&git_node(), &auth(), id(), kept);
    unknown.first().unwrap();
    assert_eq!(unknown.next(projected(&[])), Err(GitError::NotFound));
}

// Conflicts from one push get distinct ids; the shared record id is ambiguous.
#[test]
fn shared_record_conflicts() {
    let record = Ulid::from(7);
    let first = format!("refs/conflicts/heads/alpha/{record}");
    let second = format!("refs/conflicts/heads/beta/{record}");
    let first_id = parse_conflict(&first, "a").expect("first").id;
    let second_id = parse_conflict(&second, "b").expect("second").id;
    assert_ne!(first_id, second_id);
    assert_ne!(first_id, record);
    let refs = [(first.as_str(), "a"), (second.as_str(), "b")];
    let mut run = conflict_ref(&git_node(), &auth(), id(), second_id);
    run.first().unwrap();
    assert_eq!(run.next(projected(&refs)), Ok(Next::Done(second.clone())));
    let mut legacy = conflict_ref(&git_node(), &auth(), id(), record);
    legacy.first().unwrap();
    assert_eq!(legacy.next(projected(&refs)), Err(GitError::NotFound));
}

#[test]
fn graph_prefers_file() {
    let mut read = graph(&auth(), id(), "a");
    assert!(asks_store(&read.first()));
    let file = Bytes::from_static(br#"{"@graph":[]}"#);
    let answer = read.next(ran(GitEvent::File(Some(file))));
    assert_eq!(
        answer,
        Ok(Next::Done(Some(serde_json::json!({"@graph": []}))))
    );
}

#[test]
fn graph_falls_back() {
    let mut read = graph(&auth(), id(), "a");
    read.first().unwrap();
    assert!(asks_store(&read.next(ran(GitEvent::File(None)))));
    let export = Bytes::from_static(br#"{"rocrate":{"@graph":[]}}"#);
    let answer = read.next(ran(GitEvent::Exported(export)));
    assert_eq!(
        answer,
        Ok(Next::Done(Some(serde_json::json!({"@graph": []}))))
    );
}
