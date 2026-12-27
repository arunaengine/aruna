//! Tests plain RO-Crate reads, push checks, metadata merges and snapshots with real Git.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::git::{GitSnapshot, LinkedObject, MergeOutcome, Refs};
use ulid::Ulid;

async fn git(directory: &Path, args: &[&str]) -> String {
    let mut process = Command::new("git");
    process
        .current_dir(directory)
        .args([
            "-c",
            "user.name=Ada Lovelace",
            "-c",
            "user.email=ada@example.org",
        ])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        // The host's global hooks and signing settings must not apply here.
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1");
    let output = exchange(process, Bytes::new(), false)
        .await
        .expect("git runs");
    String::from_utf8(output.to_vec())
        .expect("utf-8")
        .trim()
        .to_string()
}

fn document(parts: Value, extra: Vec<Value>) -> Value {
    aruna_core::testing::crate_document(parts, extra)
}

fn listed() -> Value {
    let file = json!({"@id": "data/a.csv", "@type": "File", "name": "a.csv"});
    document(json!([{"@id": "data/a.csv"}]), vec![file])
}

/// Writes `files`, removes `removed`, and commits everything as one new commit.
async fn commit(path: &Path, files: &[(&str, &str)], removed: &[&str]) -> String {
    for (name, content) in files {
        let file = path.join(name);
        tokio::fs::create_dir_all(file.parent().expect("parent"))
            .await
            .expect("folder");
        tokio::fs::write(file, content).await.expect("write");
    }
    for name in removed {
        tokio::fs::remove_file(path.join(name))
            .await
            .expect("remove");
    }
    git(path, &["add", "-A"]).await;
    git(path, &["commit", "-q", "--allow-empty", "-m", "Change"]).await;
    git(path, &["rev-parse", "HEAD"]).await
}

async fn repository() -> (tempfile::TempDir, String) {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path();
    git(path, &["init", "-q", "--initial-branch=main"]).await;
    let text = listed().to_string();
    let files = [(CRATE_FILE, text.as_str()), ("data/a.csv", "a,b\n")];
    let first = commit(path, &files, &[]).await;
    (directory, first)
}

fn entity<'a>(document: &'a Value, id: &str) -> Option<&'a Value> {
    document["@graph"]
        .as_array()?
        .iter()
        .find(|entity| entity["@id"] == id)
}

#[tokio::test]
async fn exports_added_files() {
    let (directory, _) = repository().await;
    let path = directory.path();
    let pointer = "version https://git-lfs.github.com/spec/v1\noid sha256:\
        4d7a214614ab2935c943f9e0ff69d22eadbb8f32b1258daaa5e2ca24d17e2393\nsize 12345\n";
    let files = [
        ("data/b.csv", pointer),
        (".gitattributes", "*.csv filter=lfs\n"),
    ];
    let head = commit(path, &files, &[]).await;
    assert_eq!(layout(path, &head).await.unwrap(), Layout::RoCrate);
    let exported = crate::arc::export(path, "main").await.expect("export");
    assert_eq!(exported["commit"], head);
    let rocrate = &exported["rocrate"];
    let added = entity(rocrate, "data/b.csv").expect("unlisted file is described");
    assert_eq!(added["contentSize"], "12345");
    assert!(entity(rocrate, ".gitattributes").is_none());
    let parts = entity(rocrate, "./").unwrap()["hasPart"].clone();
    assert_eq!(parts, json!([{"@id": "data/a.csv"}, {"@id": "data/b.csv"}]));
}

#[tokio::test]
async fn checks_crate_file() {
    let (directory, first) = repository().await;
    let path = directory.path();
    check(path, &first).await.expect("valid crate");
    let invalid = json!({"@graph": []}).to_string();
    let head = commit(path, &[(CRATE_FILE, invalid.as_str())], &[]).await;
    let error = check(path, &head).await.expect_err("invalid crate");
    assert!(
        error.to_string().contains("is not a valid RO-Crate"),
        "{error}"
    );
    let head = commit(path, &[], &[CRATE_FILE]).await;
    let error = check(path, &head).await.expect_err("missing crate");
    assert!(
        error
            .to_string()
            .contains("ro-crate-metadata.json is required")
    );
}

#[tokio::test]
async fn refuses_dropped_entity() {
    let (directory, first) = repository().await;
    let path = directory.path();
    let bare = document(json!([]), Vec::new()).to_string();
    let dropped = commit(path, &[(CRATE_FILE, bare.as_str())], &[]).await;
    let error = kept(path, &first, &dropped).await.expect_err("file stays");
    assert!(
        error
            .to_string()
            .contains("data/a.csv is still in the repository")
    );
    let removed = commit(path, &[], &["data/a.csv"]).await;
    kept(path, &first, &removed)
        .await
        .expect("entity and file removed");
    git(path, &["reset", "-q", "--hard", &first]).await;
    let only_file = commit(path, &[], &["data/a.csv"]).await;
    kept(path, &first, &only_file)
        .await
        .expect("only the file removed");
}

#[tokio::test]
async fn merges_added_files() {
    let (directory, first) = repository().await;
    let path = directory.path();
    let head = commit(path, &[("data/b.csv", "c\n")], &[]).await;
    let live = listed().to_string();
    let merged = crate::arc::merge_metadata(path, (Some(&first), &head), &live, None)
        .await
        .expect("merge runs")
        .expect("merge succeeds")
        .expect("graph changes");
    let merged: Value = serde_json::from_str(&merged).unwrap();
    assert_eq!(entity(&merged, "data/b.csv").unwrap()["@type"], "File");
    let parts = &entity(&merged, "./").unwrap()["hasPart"];
    assert!(
        parts
            .as_array()
            .unwrap()
            .contains(&json!({"@id": "data/b.csv"}))
    );
    let merged = crate::arc::merge_metadata(path, (Some(&head), &head), &live, None).await;
    assert_eq!(merged.unwrap(), Ok(None));
}

// Git could join edits of distant lines, but both sides changed the file, so a user decides.
#[tokio::test]
async fn reports_shared_files() {
    let (directory, _) = repository().await;
    let path = directory.path();
    let rules = |first: &str, last: &str| format!("{first}\n\n\n\n\n\n\n\n{last}\n");
    let base = commit(path, &[(".gitignore", &rules("a", "b")), ("n", "1\n")], &[]).await;
    let target = commit(path, &[(".gitignore", &rules("c", "b")), ("n", "2\n")], &[]).await;
    git(path, &["checkout", "-q", &base]).await;
    let source = commit(path, &[(".gitignore", &rules("a", "d")), ("n", "2\n")], &[]).await;
    let merge = |source: String| {
        let target = target.clone();
        async move {
            let message = "Merge".to_string();
            crate::arc::merge(path, Ulid::nil(), &target, &source, message, 0).await
        }
    };
    // The file both sides changed to the same content is no conflict.
    let shared = MergeOutcome::Conflicts(vec![".gitignore".to_string()]);
    assert_eq!(merge(source).await.unwrap(), shared);
    let solved = commit(path, &[(".gitignore", &rules("c", "b"))], &[]).await;
    let merged = merge(solved).await.unwrap();
    assert!(matches!(merged, MergeOutcome::Merged(_)));
}

fn snapshot(jsonld: String) -> GitSnapshot {
    GitSnapshot {
        document_id: Ulid::from(7),
        event_id: Ulid::from(8),
        occurred_at_ms: 1_700_000_000_000,
        jsonld,
        objects: Vec::new(),
        message: None,
    }
}

async fn tree(path: &Path, commit: &str) -> Vec<String> {
    let listing = git(path, &["ls-tree", "-r", "--name-only", commit]).await;
    listing.lines().map(str::to_owned).collect()
}

#[tokio::test]
async fn keeps_plain_snapshots() {
    let (directory, first) = repository().await;
    let path = directory.path();
    let mut edited = listed();
    edited["@graph"][1]["name"] = json!("Renamed");
    let refs = Refs::from([("refs/heads/main".to_string(), first.clone())]);
    let (aruna, main) = crate::arc::generate(path, snapshot(edited.to_string()), &refs)
        .await
        .expect("generate runs")
        .expect("plain snapshot");
    assert_eq!(tree(path, &aruna).await, [".gitattributes", CRATE_FILE]);
    let main = main.expect("main follows the metadata");
    assert_eq!(
        tree(path, &main).await,
        [".gitattributes", "data/a.csv", CRATE_FILE]
    );
    // Every data file a client adds after cloning goes through Git LFS on its own.
    let rules = git(path, &["show", &format!("{main}:.gitattributes")]).await;
    assert_eq!(rules, crate::rocrate::LFS_RULES.trim_end());
    assert_eq!(layout(path, &main).await.unwrap(), Layout::RoCrate);
    let text = git(path, &["show", &format!("{main}:{CRATE_FILE}")]).await;
    let written: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(written, edited);
}

#[tokio::test]
async fn falls_back_plain() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path();
    git(path, &["init", "-q", "--initial-branch=main"]).await;
    let source = snapshot(listed().to_string());
    // The files a failed ARC conversion leaves the snapshot of a new repository with.
    let files = files(&source.jsonld, &source.objects).expect("plain files");
    let (aruna, main) = crate::arc::snapshot_commit(path, &source, &Refs::new(), files)
        .await
        .expect("commit");
    assert_eq!(main.as_deref(), Some(aruna.as_str()));
    assert_eq!(tree(path, &aruna).await, [".gitattributes", CRATE_FILE]);
    assert_eq!(layout(path, &aruna).await.unwrap(), Layout::RoCrate);
}

const OID: &str = "4d7a214614ab2935c943f9e0ff69d22eadbb8f32b1258daaa5e2ca24d17e2393";

/// Metadata with one stored entity and the object it names, linked at `data/c.csv`.
fn stored() -> (Value, LinkedObject) {
    let id = aruna_core::structs::storage::data::identity::content_id([5; 32]);
    let file = json!({"@id": id, "@type": "File", "name": "c.csv",
        "contentUrl": "s3://datasets-g/doc/data/c.csv", "localPath": "data/c.csv"});
    let value = document(json!([{"@id": id}]), vec![file]);
    let node = "ae58ff8833241ac82d6ff7611046ed67b5072d142c588d0063e942d9a75502b6";
    let object = aruna_core::git::StoredObject {
        node_id: node.parse().expect("node id"),
        group_id: None,
        bucket: "datasets-g".into(),
        key: "doc/data/c.csv".into(),
        version_id: Ulid::from(3),
        size: 12,
        sha256: OID.into(),
        blake3: [5; 32],
        global: None,
    };
    let linked = LinkedObject {
        entity: id,
        object,
        path: Some("data/c.csv".into()),
    };
    (value, linked)
}

#[tokio::test]
async fn snapshots_stored_files() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path();
    git(path, &["init", "-q", "--initial-branch=main"]).await;
    let (live, linked) = stored();
    let mut source = snapshot(live.to_string());
    source.objects = vec![linked];
    let (aruna, main) = crate::arc::generate(path, source, &Refs::new())
        .await
        .expect("generate runs")
        .expect("plain snapshot");
    assert_eq!(main.as_deref(), Some(aruna.as_str()));
    let listing = tree(path, &aruna).await;
    assert_eq!(listing, [".gitattributes", "data/c.csv", CRATE_FILE]);
    let pointer = git(path, &["show", &format!("{aruna}:data/c.csv")]).await;
    assert!(pointer.contains(&format!("oid sha256:{OID}")));
    let text = git(path, &["show", &format!("{aruna}:{CRATE_FILE}")]).await;
    let written: Value = serde_json::from_str(&text).unwrap();
    let copy = entity(&written, "data/c.csv").expect("entity names its path");
    assert!(copy.get("contentUrl").is_none() && copy.get("localPath").is_none());
    assert_eq!(
        entity(&written, "./").unwrap()["hasPart"],
        json!([{"@id": "data/c.csv"}])
    );
    // A clone pushed back unchanged, or with only a new commit, changes no metadata.
    git(path, &["reset", "-q", "--hard", &aruna]).await;
    let head = commit(path, &[], &[]).await;
    let graph = live.to_string();
    let merged = crate::arc::merge_metadata(path, (Some(&aruna), &head), &graph, None);
    assert_eq!(merged.await.unwrap(), Ok(None));
    // A renamed file entity updates the stored entity instead of adding one.
    let mut renamed = written.clone();
    renamed["@graph"][2]["name"] = json!("renamed.csv");
    let head = commit(path, &[(CRATE_FILE, renamed.to_string().as_str())], &[]).await;
    let merged = crate::arc::merge_metadata(path, (Some(&aruna), &head), &graph, None);
    let merged: Value = serde_json::from_str(&merged.await.unwrap().unwrap().unwrap()).unwrap();
    let graph = merged["@graph"].as_array().unwrap();
    assert_eq!(graph.len(), 3);
    assert_eq!(graph[2]["name"], "renamed.csv");
    assert_eq!(graph[2]["localPath"], "data/c.csv");
}

/// An LFS pointer file to twelve bytes of content.
fn pointer(oid: &str) -> String {
    format!("version https://git-lfs.github.com/spec/v1\noid sha256:{oid}\nsize 12\n")
}

// Content Aruna replaced follows on a main a client edited; content the client replaced stays.
#[tokio::test]
async fn follows_replaced_files() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path();
    git(path, &["init", "-q", "--initial-branch=main"]).await;
    let (mut live, linked) = stored();
    let mut refs = Refs::new();
    let advance = async |live: &Value, linked: &LinkedObject, refs: &mut Refs| {
        let mut source = snapshot(live.to_string());
        source.objects = vec![linked.clone()];
        let (aruna, main) = crate::arc::generate(path, source, refs)
            .await
            .expect("generate runs")
            .expect("plain snapshot");
        let main = main.expect("main follows");
        git(path, &["reset", "-q", "--hard", &main]).await;
        refs.insert("refs/heads/aruna".into(), aruna);
        refs.insert("refs/heads/main".into(), main);
    };
    let held = async |refs: &Refs| {
        let file = format!("{}:data/c.csv", refs["refs/heads/main"]);
        git(path, &["show", &file]).await
    };
    advance(&live, &linked, &mut refs).await;
    let pushed = commit(path, &[("notes.txt", "kept\n")], &[]).await;
    refs.insert("refs/heads/main".into(), pushed);
    let mut replaced = linked.clone();
    replaced.object.sha256 = "b".repeat(64);
    live["@graph"][2]["name"] = json!("second.csv");
    advance(&live, &replaced, &mut refs).await;
    assert_eq!(held(&refs).await, pointer(&"b".repeat(64)).trim_end());
    let listing = tree(path, &refs["refs/heads/main"]).await;
    assert!(listing.iter().any(|name| name == "notes.txt"));

    let client = pointer(&"c".repeat(64));
    let pushed = commit(path, &[("data/c.csv", client.as_str())], &[]).await;
    refs.insert("refs/heads/main".into(), pushed);
    live["@graph"][2]["name"] = json!("third.csv");
    advance(&live, &replaced, &mut refs).await;
    assert_eq!(held(&refs).await, client.trim_end());

    // A client without Git LFS pushes the bytes themselves, which count as the same content.
    let pushed = commit(path, &[("data/c.csv", "hello world\n")], &[]).await;
    refs.insert("refs/heads/main".into(), pushed);
    replaced.object.sha256 =
        "a948904f2f0f479b8f8197694b30184b0d2ed1c1cd2a1ec0fb85d299a192a447".into();
    live["@graph"][2]["name"] = json!("fourth.csv");
    advance(&live, &replaced, &mut refs).await;
    live["@graph"][2]["name"] = json!("fifth.csv");
    advance(&live, &replaced, &mut refs).await;
    assert_eq!(held(&refs).await, "hello world");
    replaced.object.sha256 = "d".repeat(64);
    live["@graph"][2]["name"] = json!("sixth.csv");
    advance(&live, &replaced, &mut refs).await;
    assert_eq!(held(&refs).await, pointer(&"d".repeat(64)).trim_end());

    // Bytes over the read limit are a client's as well: small in a push, too large to compare.
    let large = "0".repeat(aruna_core::git::MAX_GIT_BYTES + 1);
    let pushed = commit(path, &[("data/c.csv", large.as_str())], &[]).await;
    refs.insert("refs/heads/main".into(), pushed);
    live["@graph"][2]["name"] = json!("seventh.csv");
    advance(&live, &replaced, &mut refs).await;
    let file = format!("{}:data/c.csv", refs["refs/heads/main"]);
    let size = git(path, &["cat-file", "-s", &file]).await;
    assert_eq!(size, large.len().to_string());
}

// A linked file removed in Aruna leaves main when untouched, and stays if a client changed it.
#[tokio::test]
async fn removes_unlinked_files() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path();
    git(path, &["init", "-q", "--initial-branch=main"]).await;
    let (live, linked) = stored();
    let mut refs = Refs::new();
    let advance = async |live: &Value, objects: Vec<LinkedObject>, refs: &mut Refs| {
        let mut source = snapshot(live.to_string());
        source.objects = objects;
        let (aruna, main) = crate::arc::generate(path, source, refs)
            .await
            .expect("generate runs")
            .expect("plain snapshot");
        // A main that already holds the snapshot stays.
        let main = main.unwrap_or_else(|| refs["refs/heads/main"].clone());
        git(path, &["reset", "-q", "--hard", &main]).await;
        refs.insert("refs/heads/aruna".into(), aruna);
        refs.insert("refs/heads/main".into(), main);
    };
    advance(&live, vec![linked.clone()], &mut refs).await;
    let pushed = commit(path, &[("notes.txt", "kept\n")], &[]).await;
    refs.insert("refs/heads/main".into(), pushed);
    // The dataset still names the file, but its object cannot be read now: main keeps it.
    advance(&live, Vec::new(), &mut refs).await;
    let listing = tree(path, &refs["refs/heads/main"]).await;
    assert!(
        listing.iter().any(|name| name == "data/c.csv"),
        "{listing:?}"
    );
    advance(&live, vec![linked.clone()], &mut refs).await;
    let empty = document(json!([]), Vec::new());
    advance(&empty, Vec::new(), &mut refs).await;
    let listing = tree(path, &refs["refs/heads/main"]).await;
    assert!(
        !listing.iter().any(|name| name == "data/c.csv"),
        "{listing:?}"
    );
    assert!(
        listing.iter().any(|name| name == "notes.txt"),
        "{listing:?}"
    );

    // A dataset imported again names the file by its path alone, so main keeps it.
    advance(&live, vec![linked.clone()], &mut refs).await;
    let file = json!({"@id": "data/c.csv", "@type": "File", "name": "c.csv"});
    let imported = document(json!([{"@id": "data/c.csv"}]), vec![file]);
    advance(&imported, Vec::new(), &mut refs).await;
    let listing = tree(path, &refs["refs/heads/main"]).await;
    assert!(
        listing.iter().any(|name| name == "data/c.csv"),
        "{listing:?}"
    );

    // Re-link, let a client replace the file on main, then remove it in Aruna: client's stays.
    advance(&live, vec![linked], &mut refs).await;
    let client = pointer(&"c".repeat(64));
    let pushed = commit(path, &[("data/c.csv", client.as_str())], &[]).await;
    refs.insert("refs/heads/main".into(), pushed);
    advance(&empty, Vec::new(), &mut refs).await;
    let file = format!("{}:data/c.csv", refs["refs/heads/main"]);
    assert_eq!(git(path, &["show", &file]).await, client.trim_end());
}

// A main nobody edited keeps a file the dataset still names, and drops one it no longer names.
#[tokio::test]
async fn untouched_main_keeps() {
    let file = json!({"@id": "data/c.csv", "@type": "File", "name": "c.csv"});
    let imported = document(json!([{"@id": "data/c.csv"}]), vec![file]);
    let (live, linked) = stored();
    let empty = document(json!([]), Vec::new());
    for (next, kept) in [(&imported, true), (&live, true), (&empty, false)] {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path();
        git(path, &["init", "-q", "--initial-branch=main"]).await;
        let mut refs = Refs::new();
        for (document, objects) in [(&live, vec![linked.clone()]), (next, Vec::new())] {
            let mut source = snapshot(document.to_string());
            source.objects = objects;
            let made = crate::arc::generate(path, source, &refs).await;
            let (aruna, main) = made.expect("generate runs").expect("plain snapshot");
            refs.insert("refs/heads/aruna".into(), aruna);
            if let Some(main) = main {
                refs.insert("refs/heads/main".into(), main);
            }
        }
        let listing = tree(path, &refs["refs/heads/main"]).await;
        let held = listing.iter().any(|name| name == "data/c.csv");
        assert_eq!(held, kept, "{next}: {listing:?}");
    }
}

// A linked LICENSE is a file like any other here, and a file a client made executable stays so.
#[cfg(unix)]
#[tokio::test]
async fn replaces_linked_license() {
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path();
    git(path, &["init", "-q", "--initial-branch=main"]).await;
    let (mut live, mut linked) = stored();
    linked.path = Some("LICENSE".into());
    let mut refs = Refs::new();
    for oid in ["a", "b"] {
        linked.object.sha256 = oid.repeat(64);
        live["@graph"][2]["name"] = json!(oid);
        let mut source = snapshot(live.to_string());
        source.objects = vec![linked.clone()];
        let snapshot = crate::arc::generate(path, source, &refs).await;
        let (aruna, main) = snapshot.expect("generate runs").expect("plain snapshot");
        git(
            path,
            &["reset", "-q", "--hard", &main.expect("main follows")],
        )
        .await;
        let mode = std::fs::Permissions::from_mode(0o755);
        std::fs::set_permissions(path.join("LICENSE"), mode).expect("mode is set");
        let notes = commit(path, &[("notes.txt", oid)], &[]).await;
        refs.insert("refs/heads/aruna".into(), aruna);
        refs.insert("refs/heads/main".into(), notes);
        let parent = git(path, &["ls-tree", "HEAD^", "LICENSE"]).await;
        assert_eq!(parent.starts_with("100755"), oid == "b", "{parent}");
    }
    let held = git(path, &["show", "HEAD:LICENSE"]).await;
    assert_eq!(held, pointer(&"b".repeat(64)).trim_end());
}

/// A snapshot source with `count` linked files.
fn many(count: usize) -> GitSnapshot {
    let (live, linked) = stored();
    let mut source = snapshot(live.to_string());
    let object = |index: usize| LinkedObject {
        entity: format!("data/{index}.csv"),
        path: Some(format!("data/{index}.csv")),
        ..linked.clone()
    };
    source.objects = (0..count).map(object).collect();
    source
}

// Older repositories hold snapshots with more paths than a push may have.
#[tokio::test]
async fn reads_large_snapshots() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path();
    git(path, &["init", "-q", "--initial-branch=main"]).await;
    let source = many(9_999);
    let files = files(&source.jsonld, &source.objects).expect("plain files");
    let (aruna, _) = crate::arc::snapshot_commit(path, &source, &Refs::new(), files)
        .await
        .expect("commit");
    let rocrate = read(path, &aruna).await.expect("tree is read");
    assert!(rocrate.is_ok());
}

// A snapshot has to fit the paths a push may have, its two metadata files included.
#[tokio::test]
async fn refuses_large_snapshots() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path();
    git(path, &["init", "-q", "--initial-branch=main"]).await;
    let (aruna, _) = crate::arc::generate(path, many(9_998), &Refs::new())
        .await
        .expect("generate runs")
        .expect("snapshot fits");
    assert_eq!(tree(path, &aruna).await.len(), 10_000);
    let error = crate::arc::generate(path, many(9_999), &Refs::new())
        .await
        .expect("generate runs")
        .expect_err("one path too many");
    assert!(error.contains("at most 10000 files"), "{error}");

    // The files a client added to a branch count as well.
    let (live, linked) = stored();
    let mut source = snapshot(live.to_string());
    source.objects = vec![linked];
    let refs = Refs::from([("refs/heads/main".to_string(), aruna.clone())]);
    let main = crate::arc::generate(path, source.clone(), &refs)
        .await
        .expect("generate runs");
    let draft = crate::arc::edit(path, &aruna, source, "Edit".into())
        .await
        .expect("edit runs");
    let full = "a Git repository holds at most 10000 files, but this dataset needs 10001";
    let refused = Some(full.to_string());
    assert_eq!([main.err(), draft.err()], [refused.clone(), refused]);
}

#[tokio::test]
async fn switches_arc_main() {
    let (directory, first) = repository().await;
    let path = directory.path();
    let pointer =
        format!("version https://git-lfs.github.com/spec/v1\noid sha256:{OID}\nsize 12\n");
    let arc_files = [
        (INVESTIGATION, "PK\x03\x04"),
        ("aruna-metadata.json", "{}"),
        ("dataset/c.csv", pointer.as_str()),
        ("notes.txt", "kept\n"),
    ];
    let arc = commit(path, &arc_files, &[]).await;
    assert_eq!(layout(path, &arc).await.unwrap(), Layout::Arc);
    let (live, linked) = stored();
    let mut source = snapshot(live.to_string());
    source.objects = vec![linked];
    // A client-edited main: the snapshot is merged into it rather than replacing it.
    let refs = Refs::from([
        ("refs/heads/main".to_string(), arc.clone()),
        ("refs/heads/aruna".to_string(), first),
    ]);
    let (_, main) = crate::arc::generate(path, source, &refs)
        .await
        .expect("generate runs")
        .expect("plain snapshot");
    let main = main.expect("main follows");
    assert_eq!(layout(path, &main).await.unwrap(), Layout::RoCrate);
    let listing = tree(path, &main).await;
    assert_eq!(
        listing,
        [
            ".gitattributes",
            "data/a.csv",
            "data/c.csv",
            "notes.txt",
            CRATE_FILE
        ]
    );
}

// An ARC snapshot also holds the pointers of clients, so a change to plain files removes none.
#[tokio::test]
async fn keeps_arc_pointers() {
    let (directory, _) = repository().await;
    let path = directory.path();
    let client = pointer(&"c".repeat(64));
    let arc_files = [
        (INVESTIGATION, "PK\x03\x04"),
        ("aruna-metadata.json", "{}"),
        ("assays/x.csv", client.as_str()),
    ];
    let aruna = commit(path, &arc_files, &[]).await;
    let main = commit(path, &[("notes.txt", "kept\n")], &[]).await;
    let refs = Refs::from([
        ("refs/heads/main".to_string(), main),
        ("refs/heads/aruna".to_string(), aruna),
    ]);
    let empty = document(json!([]), Vec::new());
    let (_, main) = crate::arc::generate(path, snapshot(empty.to_string()), &refs)
        .await
        .expect("generate runs")
        .expect("plain snapshot");
    let listing = tree(path, &main.expect("main follows")).await;
    assert!(
        listing.iter().any(|name| name == "assays/x.csv"),
        "{listing:?}"
    );
}

#[tokio::test]
async fn small_snapshot_diffs() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path();
    git(path, &["init", "-q", "--initial-branch=main"]).await;
    let mut value = listed();
    value["@graph"][1]["variableMeasured"] = json!(["depth"]);
    let (first, _) = crate::arc::generate(path, snapshot(value.to_string()), &Refs::new())
        .await
        .expect("generate runs")
        .expect("snapshot");
    value["@graph"][1]["variableMeasured"] = json!(["depth", "stuff"]);
    let refs = Refs::from([
        ("refs/heads/main".to_string(), first.clone()),
        ("refs/heads/aruna".to_string(), first.clone()),
    ]);
    let (second, _) = crate::arc::generate(path, snapshot(value.to_string()), &refs)
        .await
        .expect("generate runs")
        .expect("snapshot");
    let stat = git(path, &["diff", "--numstat", &first, &second]).await;
    let counts: Vec<&str> = stat.split_whitespace().collect();
    let [added, deleted, file] = counts[..] else {
        panic!("one changed file expected: {stat}");
    };
    assert_eq!(file, CRATE_FILE);
    let lines = added.parse::<u32>().unwrap() + deleted.parse::<u32>().unwrap();
    assert!(lines <= 3, "{stat}");
}

#[tokio::test]
async fn reports_main_layout() {
    let root = tempfile::tempdir().expect("temporary directory");
    let id = Ulid::from(9);
    let path = root.path().join(format!("{id}.git"));
    tokio::fs::create_dir(&path).await.expect("folder");
    git(&path, &["init", "-q", "--initial-branch=main"]).await;
    let text = listed().to_string();
    commit(&path, &[(CRATE_FILE, text.as_str())], &[]).await;
    let store = crate::git::GitStore::new(root.path().to_path_buf(), "helper".into());
    let layout = async |revision: &str| {
        let effect = aruna_core::git::GitEffect::Layout {
            document_id: id,
            revision: revision.into(),
        };
        let actor = aruna_core::user::id::UserId::nil(
            aruna_core::structs::identity::realm::RealmId([1; 32]),
        );
        match store.execute(effect, actor).await.expect("layout runs") {
            aruna_core::git::GitEvent::Layout(layout) => layout,
            _ => panic!("unexpected event"),
        }
    };
    assert_eq!(layout("main").await, Some(Layout::RoCrate));
    commit(&path, &[(INVESTIGATION, "PK\x03\x04")], &[]).await;
    assert_eq!(layout("main").await, Some(Layout::Arc));
    assert_eq!(layout("missing").await, None);
}
