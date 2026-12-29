//! Tests editing drafts and merging branches call by call.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::git::{FileChangeKind, LfsLock};
use serde_json::json;

use super::super::testing::{
    asks_child, asks_store, auth, child, commit, dataset, git_node, projection, ran, record,
};
use super::*;

const DRAFT: &str = "refs/heads/draft";

fn id() -> Ulid {
    dataset().document_id
}

fn opened(refs: &[(&str, &str)]) -> IoResult {
    child(Ok::<Opened, GitError>((dataset(), projection(refs))))
}

fn options(expected: Option<&str>) -> WriteOptions {
    WriteOptions {
        message: None,
        expected: expected.map(str::to_owned),
    }
}

fn published() -> IoResult {
    let change = aruna_core::git::GitChange::Unlock { id: Ulid::from(9) };
    child(Ok::<_, GitError>(record(1, change)))
}

fn changed(path: &str) -> IoResult {
    child(Ok::<_, GitError>(vec![FileChange {
        path: path.to_string(),
        change: FileChangeKind::Modified,
    }]))
}

fn editing() -> EditOperation {
    edit(
        &git_node(),
        &auth(),
        id(),
        "draft",
        "{}".to_string(),
        options(None),
    )
}

/// An edit stepped to the answer of the store's edit.
fn edited() -> EditOperation {
    let mut run = editing();
    assert!(asks_child(&run.first()));
    assert!(asks_child(&run.next(opened(&[(DRAFT, "old")]))));
    let links = child(Ok::<_, GitError>(Vec::<LinkedObject>::new()));
    assert!(asks_store(&run.next(links)));
    run
}

// Protected branches change only through the metadata document.
#[test]
fn protected_branch_refused() {
    let mut run = edit(
        &git_node(),
        &auth(),
        id(),
        "main",
        "{}".to_string(),
        options(None),
    );
    assert!(matches!(run.first(), Err(GitError::Refused(_))));
}

// Edits hold the repository and need the expected head.
#[test]
fn edit_checks_head() {
    let run = editing();
    assert_eq!(run.hold_scope(), Some(HoldScope::GitRepository(id())));
    let mut stale = edit(
        &git_node(),
        &auth(),
        id(),
        "draft",
        "{}".to_string(),
        options(Some("other")),
    );
    stale.first().unwrap();
    assert_eq!(stale.next(opened(&[(DRAFT, "old")])), Err(GitError::Stale));
}

#[test]
fn missing_draft_refused() {
    let mut run = editing();
    run.first().unwrap();
    assert_eq!(run.next(opened(&[])), Err(GitError::NotFound));
}

// An edit that changes nothing is answered without a record.
#[test]
fn unchanged_edit_unrecorded() {
    let mut run = edited();
    let same = ran(GitEvent::Edited(Ok("old".to_string())));
    assert!(asks_child(&run.next(same)));
    assert_eq!(run.step, EditStep::Log);
}

// A client's commit stays a client's commit when an edit changes nothing on it.
#[test]
fn unchanged_edit_untrusted() {
    let mut run = edited();
    let same = ran(GitEvent::Edited(Ok("old".to_string())));
    run.next(same).unwrap();
    let mut info = commit("old");
    info.message = "Imported\n\nAruna-User: someone\n".to_string();
    let logged = child(Ok::<_, GitError>(vec![info]));
    assert!(asks_child(&run.next(logged)));
    let Ok(Next::Done(shown)) = run.next(child(Ok::<_, GitError>(Vec::<Named>::new()))) else {
        panic!("expected the version");
    };
    assert_eq!(shown.user_id, None);
}

// The snapshot carries the runner's time, not a clock read.
#[test]
fn edit_uses_stamp() {
    let mut run = editing();
    run.stamp(77);
    assert_eq!(run.now_ms, 77);
}

// A new version is packed, recorded and shown with the moved branch.
#[test]
fn edit_recorded() {
    let mut run = edited();
    assert!(asks_child(
        &run.next(ran(GitEvent::Edited(Ok("new".to_string()))))
    ));
    assert!(asks_child(&run.next(changed("a.txt"))));
    let pack = child(Ok::<_, GitError>(Bytes::from_static(b"pack")));
    assert!(asks_child(&run.next(pack)));
    assert!(asks_child(&run.next(published())));
    let logged = child(Ok::<_, GitError>(vec![commit("new")]));
    assert!(asks_child(&run.next(logged)));
    let Ok(Next::Done(shown)) = run.next(child(Ok::<_, GitError>(Vec::<Named>::new()))) else {
        panic!("expected the version");
    };
    assert_eq!(shown.branches, vec!["draft".to_string()]);
}

// A file another user locked refuses the edit.
#[test]
fn locked_path_refused() {
    let mut run = edited();
    run.next(ran(GitEvent::Edited(Ok("new".to_string()))))
        .unwrap();
    let mut known = projection(&[(DRAFT, "old")]);
    let other = aruna_core::user::id::UserId::nil(
        aruna_core::structs::identity::realm::RealmId::from_bytes([9; 32]),
    );
    let lock = LfsLock {
        id: Ulid::from(1),
        path: "a.txt".to_string(),
        user_id: other,
        locked_at_ms: 1,
        claim: Ulid::from(1),
    };
    known.state.locks.insert("a.txt".to_string(), lock);
    run.opened = Some((dataset(), known));
    let expected = GitError::Locked("a.txt".to_string());
    assert_eq!(run.next(changed("a.txt")), Err(expected));
}

fn into(refs: &[(&str, &str)], branch: &str, expected: Option<&str>) -> MergeIntoOperation {
    let scope = MergeScope {
        node: git_node(),
        auth: auth(),
        document: dataset(),
        projection: projection(refs),
    };
    merge_into(
        scope,
        "source".to_string(),
        branch,
        options(expected),
        Vec::new(),
    )
}

/// A merge into main stepped to the verdict on its metadata.
fn checking() -> MergeIntoOperation {
    let mut run = merging();
    let merged = MergeOutcome::Merged("new".to_string());
    assert!(asks_child(&run.next(ran(GitEvent::Merged(merged)))));
    assert!(asks_child(&run.next(changed("a.txt"))));
    assert_eq!(run.step, IntoStep::Check);
    run
}

// Metadata the document refuses refuses the merge into main before anything is recorded.
#[test]
fn invalid_merge_refused() {
    let refused = GitError::Refused("profile".to_string());
    let answer = checking().next(child(Err::<(), _>(refused)));
    assert_eq!(answer, Err(GitError::Refused("profile".to_string())));
}

/// A merge into main stepped to the answer of the Git merge.
fn merging() -> MergeIntoOperation {
    let mut run = into(&[("refs/heads/main", "target")], "main", None);
    assert!(asks_store(&run.first()));
    assert!(asks_store(&run.next(ran(GitEvent::Resolved(None)))));
    run
}

#[test]
fn outer_merge_resolves() {
    let mut run = merge(&git_node(), &auth(), id(), "draft", "main", options(None));
    assert_eq!(run.hold_scope(), Some(HoldScope::GitRepository(id())));
    assert!(asks_child(&run.first()));
    assert!(asks_child(&run.next(opened(&[]))));
    let source = child(Ok::<_, GitError>("source".to_string()));
    assert!(asks_child(&run.next(source)));
    let merged = Merged {
        version: "new".to_string(),
        fast_forward: false,
    };
    let answer = run.next(child(Ok::<_, GitError>(merged.clone())));
    assert_eq!(answer, Ok(Next::Done(merged)));
}

/// An outer merge of the draft that expects `seen` as the draft's head, stepped to its resolve.
fn expecting(seen: &str) -> MergeOperation {
    let mut run = merge(&git_node(), &auth(), id(), "draft", "main", options(None))
        .with_expected_source(Some(seen.to_string()));
    assert!(asks_child(&run.first()));
    let refs = [("refs/heads/main", "target"), (DRAFT, "moved")];
    assert!(asks_child(&run.next(opened(&refs))));
    run
}

// A draft that moved while main stayed put refuses the merge before anything is written.
#[test]
fn stale_source_refused() {
    let mut run = expecting("seen");
    let moved = child(Ok::<_, GitError>("moved".to_string()));
    assert_eq!(run.next(moved), Err(GitError::Stale));
    assert_eq!(run.step, MergeStep::Resolve);
}

#[test]
fn current_source_merges() {
    let mut run = expecting("moved");
    let moved = child(Ok::<_, GitError>("moved".to_string()));
    assert!(asks_child(&run.next(moved)));
    assert_eq!(run.step, MergeStep::Merge);
}

#[test]
fn snapshot_branch_refused() {
    let mut run = into(&[], "aruna", None);
    assert!(matches!(run.first(), Err(GitError::Refused(_))));
}

#[test]
fn stale_target_refused() {
    let mut run = into(&[("refs/heads/main", "target")], "main", Some("other"));
    assert_eq!(run.first(), Err(GitError::Stale));
}

/// The metadata of one side, with `property` of the root set to `value`.
fn side(property: &str, value: &str) -> IoResult {
    let graph = json!({"@graph": [{"@id": "./", property: value}]});
    child(Ok::<_, GitError>(Some(graph)))
}

/// A merge into main stepped to its answer about `property`, which the full graphs of both sides
/// changed; the metadata derived from the ISA files has `name` where both changed `derived`.
fn comparing(derived: &str, property: &str) -> MergeTurn {
    let mut run = into(&[("refs/heads/main", "target")], "main", None);
    run.first().unwrap();
    let base = ran(GitEvent::Resolved(Some("base".to_string())));
    assert!(asks_child(&run.next(base)));
    for value in ["base", "ours", "theirs"] {
        assert!(asks_child(&run.next(side(derived, value))));
    }
    assert!(asks_child(&run.next(side(property, "base"))));
    assert!(asks_child(&run.next(side(property, "ours"))));
    run.next(side(property, "theirs"))
}

// Properties both sides changed differently refuse the merge before Git runs, each named once.
#[test]
fn property_conflict_refused() {
    let Err(GitError::MergeConflict(conflict)) = comparing("name", "name") else {
        panic!("expected the conflict");
    };
    assert_eq!(conflict.properties.len(), 1);
}

// The ISA files of an ARC do not hold every property, so its full graphs are compared too.
#[test]
fn graph_conflict_refused() {
    let Err(GitError::MergeConflict(conflict)) = comparing("name", "custom") else {
        panic!("expected the conflict");
    };
    let named: Vec<_> = (conflict.properties.iter())
        .map(|found| found.property.as_str())
        .collect();
    assert_eq!(named, ["name", "custom"]);
}

// A side without readable metadata leaves the decision to Git.
#[test]
fn unreadable_crate_merges() {
    let mut run = into(&[("refs/heads/main", "target")], "main", None);
    run.first().unwrap();
    run.next(ran(GitEvent::Resolved(Some("base".to_string()))))
        .unwrap();
    let none = || child(Ok::<Option<Value>, GitError>(None));
    assert!(asks_child(&run.next(none())));
    assert!(asks_store(&run.next(none())));
    assert_eq!(run.step, IntoStep::Merge);
}

// Both sides may add files, since the merge joins the list of parts. A plain RO-Crate holds them
// in the first graph already.
#[test]
fn added_parts_merge() {
    let mut run = into(&[("refs/heads/main", "target")], "main", None);
    run.first().unwrap();
    run.next(ran(GitEvent::Resolved(Some("base".to_string()))))
        .unwrap();
    for value in ["base", "ours", "theirs"] {
        assert!(asks_child(&run.next(side("hasPart", value))));
    }
    run.next(side("hasPart", "base")).unwrap();
    run.next(side("hasPart", "ours")).unwrap();
    assert!(asks_store(&run.next(side("hasPart", "theirs"))));
}

// The graph of a side can lack a study that only its ISA files name, so a person decides.
#[test]
fn added_studies_refused() {
    let study = |value: &str| {
        let graph = json!({"@graph": [{"@id": "./", "hasPart": value},
            {"@id": value, "additionalType": "Study"}]});
        child(Ok::<_, GitError>(Some(graph)))
    };
    let mut run = into(&[("refs/heads/main", "target")], "main", None);
    run.first().unwrap();
    run.next(ran(GitEvent::Resolved(Some("base".to_string()))))
        .unwrap();
    for value in ["base", "ours", "theirs", "base", "ours"] {
        assert!(asks_child(&run.next(study(value))));
    }
    assert!(matches!(
        run.next(study("theirs")),
        Err(GitError::MergeConflict(_))
    ));
}

#[test]
fn file_conflict_reported() {
    let conflicts = MergeOutcome::Conflicts(vec!["a.txt".to_string()]);
    assert!(matches!(
        merging().next(ran(GitEvent::Merged(conflicts))),
        Err(GitError::MergeConflict(_))
    ));
}

// Nothing to merge records nothing.
#[test]
fn current_target_finishes() {
    let done = Merged {
        version: "target".to_string(),
        fast_forward: false,
    };
    let answer = merging().next(ran(GitEvent::Merged(MergeOutcome::UpToDate)));
    assert_eq!(answer, Ok(Next::Done(done)));
}

// A merge into main is recorded first, and its metadata follows without failing the merge.
#[test]
fn main_merge_applies() {
    let mut run = checking();
    assert!(asks_child(&run.next(child(Ok::<(), GitError>(())))));
    let pack = child(Ok::<_, GitError>(Bytes::from_static(b"pack")));
    assert!(asks_child(&run.next(pack)));
    assert!(asks_child(&run.next(published())));
    assert_eq!(run.step, IntoStep::Pending);
    let waits = child(Err::<(), _>(GitError::Unavailable));
    let done = Merged {
        version: "new".to_string(),
        fast_forward: false,
    };
    assert_eq!(run.next(waits), Ok(Next::Done(done)));
}

fn conflict_ref(kind: &str, conflict: Ulid) -> String {
    format!("refs/conflicts/{kind}/draft/{conflict}")
}

fn resolving(conflict: Ulid) -> ResolveConflictOperation {
    let mut run = resolve_conflict(&git_node(), &auth(), (id(), conflict), None);
    assert_eq!(run.hold_scope(), Some(HoldScope::GitRepository(id())));
    assert!(asks_child(&run.first()));
    run
}

#[test]
fn unknown_conflict_missing() {
    let answer = resolving(Ulid::from(7)).next(opened(&[]));
    assert_eq!(answer, Err(GitError::NotFound));
}

// Tags never move, so a kept tag cannot be merged.
#[test]
fn kept_tag_refused() {
    let conflict = Ulid::from(7);
    let name = conflict_ref("tags", conflict);
    let answer = resolving(conflict).next(opened(&[(&name, "kept")]));
    assert!(matches!(answer, Err(GitError::Refused(_))));
}

#[test]
fn kept_branch_merged() {
    let conflict = Ulid::from(7);
    let name = conflict_ref("heads", conflict);
    let mut run = resolving(conflict);
    assert!(asks_child(&run.next(opened(&[(&name, "kept")]))));
    let merged = Merged {
        version: "new".to_string(),
        fast_forward: true,
    };
    let answer = run.next(child(Ok::<_, GitError>(merged.clone())));
    assert_eq!(answer, Ok(Next::Done(merged)));
}

// Shared record ids must not merge the wrong conflict; each derived id picks its own ref.
#[test]
fn resolves_shared_record() {
    let record = Ulid::from(7);
    let branch = conflict_ref("heads", record);
    let tag = conflict_ref("tags", record);
    let branch_id = super::super::versions::parse_conflict(&branch, "a")
        .expect("branch")
        .id;
    let tag_id = super::super::versions::parse_conflict(&tag, "b")
        .expect("tag")
        .id;
    assert_ne!(branch_id, tag_id);
    let refs = [(branch.as_str(), "a"), (tag.as_str(), "b")];
    let answer = resolving(record).next(opened(&refs));
    assert_eq!(answer, Err(GitError::NotFound));
    // Tag sorts after heads; resolving its id must refuse the tag instead of merging the branch.
    let answer = resolving(tag_id).next(opened(&refs));
    assert!(matches!(answer, Err(GitError::Refused(_))));
    let mut run = resolving(branch_id);
    assert!(asks_child(&run.next(opened(&refs))));
}
