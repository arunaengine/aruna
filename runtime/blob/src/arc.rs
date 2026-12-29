//! Converts ISA metadata, records ARC snapshots and merges them into main.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::git::{command, exchange};
use aruna_core::git::{GitSnapshot, LfsObject, LinkedObject, MAX_GIT_BYTES, MergeOutcome, Refs};
use aruna_core::repo_layout::{
    ARUNA_FILE, CRATE_FILE, INVESTIGATION, Layout, entity_path, is_file, metadata_layout,
    metadata_text,
};
use aruna_core::structs::checksum::{HASH_SHA256, Hasher};
use aruna_core::structs::storage::data::identity::{DataIdentity, text_values};
use aruna_core::structs::storage::dataset_location::DatasetLocation;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;
use tokio::process::Command;
use ulid::Ulid;

pub(crate) type Files = BTreeMap<String, (String, Vec<u8>)>;

pub(crate) type Pointers = std::collections::BTreeSet<String>;

/// Paths a pushed commit may have. A snapshot stays within them, so its clone can be pushed.
pub(crate) const MAX_PATHS: usize = 10_000;

pub async fn convert(request: Value) -> std::io::Result<Value> {
    let mut process = Command::new("python3");
    process.args(["-c", include_str!("arc.py")]);
    let bytes = serde_json::to_vec(&request).map_err(std::io::Error::other)?;
    if bytes.len() > MAX_GIT_BYTES {
        return Err(std::io::Error::other("ARC conversion exceeds limit"));
    }
    let output = exchange(process, bytes.into(), false).await?;
    serde_json::from_slice(&output).map_err(std::io::Error::other)
}

pub async fn export(directory: &Path, revision: &str) -> std::io::Result<Value> {
    if revision.is_empty() || revision.starts_with('-') || revision.len() > 256 {
        return Err(std::io::Error::other("invalid Git revision"));
    }
    let oid = command(
        directory,
        &["rev-parse", "--verify", &format!("{revision}^{{commit}}")],
    )
    .await?;
    let oid = std::str::from_utf8(&oid)
        .map_err(std::io::Error::other)?
        .trim();
    if crate::rocrate::layout(directory, oid).await? == Layout::RoCrate {
        return crate::rocrate::export(directory, oid).await;
    }
    let tree = command(directory, &["ls-tree", "-rlz", oid]).await?;
    let mut files = BTreeMap::new();
    let mut total = 0usize;
    for row in tree.split(|byte| *byte == 0).filter(|row| !row.is_empty()) {
        let row = std::str::from_utf8(row).map_err(std::io::Error::other)?;
        let (header, path) = row
            .split_once('\t')
            .ok_or_else(|| std::io::Error::other("invalid Git tree"))?;
        let fields: Vec<_> = header.split_whitespace().collect();
        if fields.len() != 4
            || fields[1] != "blob"
            || !matches!(fields[0], "100644" | "100755")
            || files.len() >= 10000
        {
            return Err(std::io::Error::other("unsupported ARC tree"));
        }
        let data = command(directory, &["cat-file", "blob", fields[2]]).await?;
        total = total.saturating_add(data.len());
        if total > MAX_GIT_BYTES / 2 {
            return Err(std::io::Error::other(
                "ARC Git files exceed limit; use LFS for large data",
            ));
        }
        files.insert(path.to_string(), STANDARD.encode(data));
    }
    let mut result = convert(json!({"mode":"inspect", "files":files})).await?;
    result["commit"] = json!(oid);
    Ok(result)
}

/// Builds the `aruna` commit for `source` and, when main must follow, the main commit.
/// No ref moves: refs change only through replicated records. Unrepresentable metadata is an
/// `Err` value, never a fabricated commit.
pub async fn generate(
    directory: &Path,
    source: GitSnapshot,
    refs: &Refs,
) -> std::io::Result<Result<(String, Option<String>), String>> {
    let main = refs.get("refs/heads/main").cloned();
    let converted = (
        source.document_id,
        source.jsonld.as_str(),
        source.objects.as_slice(),
    );
    let (files, pointers) = match snapshot_files(directory, converted, main.as_deref()).await? {
        Ok(converted) => converted,
        Err(error) => return Ok(Err(error)),
    };
    let (aruna, main) = snapshot_commit(directory, &source, refs, (files, pointers)).await?;
    let Some(main) = main else {
        return Ok(Ok((aruna, None)));
    };
    Ok(pushable(directory, main)
        .await?
        .map(|main| (aruna, Some(main))))
}

/// Commits `files` on `aruna` and, when main must follow, merges them into main.
pub(crate) async fn snapshot_commit(
    directory: &Path,
    source: &GitSnapshot,
    refs: &Refs,
    (files, pointers): (Files, Pointers),
) -> std::io::Result<(String, Option<String>)> {
    let previous = refs.get("refs/heads/aruna").cloned();
    let main = refs.get("refs/heads/main").cloned();
    let trailer = format!("\n\nAruna-Revision: {}\n", source.event_id);
    let tree = write_tree(directory, None, &files, &[]).await?;
    if let Some(previous) = &previous {
        let unchanged = command(directory, &["rev-parse", &format!("{previous}^{{tree}}")]).await?;
        if std::str::from_utf8(&unchanged)
            .map_err(std::io::Error::other)?
            .trim()
            == tree
        {
            return Ok((previous.clone(), None));
        }
    }
    let parents: Vec<&str> = previous.iter().map(String::as_str).collect();
    let message = snapshot_message(source.message.as_deref(), &trailer);
    let commit = commit_tree(directory, &tree, &parents, message, source.occurred_at_ms).await?;
    let main = match main.as_deref() {
        None => Some(commit.clone()),
        Some(main)
            if previous.as_deref() == Some(main)
                && !loses_file(directory, main, &files).await? =>
        {
            Some(commit.clone())
        }
        Some(main) => match reconcile(directory, main, previous.as_deref(), &files, &pointers)
            .await?
        {
            Some(tree) => {
                let message = format!("Merge Aruna metadata into main{trailer}");
                let parents = [main, commit.as_str()];
                Some(commit_tree(directory, &tree, &parents, message, source.occurred_at_ms).await?)
            }
            None => None,
        },
    };
    Ok((commit, main))
}

/// Commits the snapshot's metadata on top of `head`, keeping client files and equivalent
/// workbooks. Returns `head` itself when nothing changes.
pub async fn edit(
    directory: &Path,
    head: &str,
    source: GitSnapshot,
    message: String,
) -> std::io::Result<Result<String, String>> {
    let converted = (
        source.document_id,
        source.jsonld.as_str(),
        source.objects.as_slice(),
    );
    let (files, pointers) = match snapshot_files(directory, converted, Some(head)).await? {
        Ok(converted) => converted,
        Err(error) => return Ok(Err(error)),
    };
    match reconcile(directory, head, None, &files, &pointers).await? {
        Some(tree) => {
            let commit =
                commit_tree(directory, &tree, &[head], message, source.occurred_at_ms).await?;
            pushable(directory, commit).await
        }
        None => Ok(Ok(head.to_string())),
    }
}

/// Commits `files` on top of `head`: each path gets its bytes as a regular file, `None` removes
/// it. An unchanged tree answers `head` itself; an invalid path is an `Err` value.
pub async fn commit_files(
    directory: &Path,
    head: &str,
    files: Vec<(String, Option<Bytes>)>,
    (message, occurred_at_ms): (String, u64),
) -> std::io::Result<Result<String, String>> {
    let mut overlay = Files::new();
    let mut removed = Vec::new();
    for (path, content) in files {
        if !aruna_core::git::valid_path(&path) {
            return Ok(Err(format!("{path} is not a valid repository path")));
        }
        match content {
            Some(bytes) => {
                overlay.insert(path, ("100644".into(), bytes.to_vec()));
            }
            None => removed.push(path),
        }
    }
    let tree = write_tree(directory, Some(head), &overlay, &removed).await?;
    let current = command(directory, &["rev-parse", &format!("{head}^{{tree}}")]).await?;
    if std::str::from_utf8(&current)
        .map_err(std::io::Error::other)?
        .trim()
        == tree
    {
        return Ok(Ok(head.to_string()));
    }
    Ok(Ok(commit_tree(
        directory,
        &tree,
        &[head],
        message,
        occurred_at_ms,
    )
    .await?))
}

/// Applies the ISA and `aruna-metadata.json` values changed from `old` to `new` onto the
/// `graph` JSON-LD. Returns the merged JSON-LD, or `None` when the graph stays the same.
pub async fn merge_metadata(
    directory: &Path,
    (old, new): (Option<&str>, &str),
    graph: &str,
    location: Option<&DatasetLocation>,
) -> std::io::Result<Result<Option<String>, String>> {
    if crate::rocrate::layout(directory, new).await? == Layout::RoCrate {
        return crate::rocrate::merge_metadata(directory, (old, new), graph, location).await;
    }
    let derived = export(directory, new).await?;
    if let Some(error) = derived["error"].as_str() {
        return Ok(Err(error.into()));
    }
    let (mut base, mut json_base) = (Value::Null, None);
    if let Some(old) = old {
        base = export(directory, old)
            .await
            .ok()
            .and_then(|value| value.get("rocrate").cloned())
            .unwrap_or(Value::Null);
        json_base = metadata_file(directory, old).await;
    }
    let merged = convert(json!({"mode": "merge", "graph": graph, "base": base,
        "new": derived["rocrate"], "json_base": json_base,
        "json_new": metadata_file(directory, new).await}))
    .await?;
    if let Some(error) = merged["error"].as_str() {
        return Ok(Err(error.into()));
    }
    Ok(Ok(merged["jsonld"].as_str().map(str::to_owned)))
}

/// Merges `source` into `target`. Conflicting metadata files are
/// resolved by merging the metadata and regenerating them; other conflicts are returned.
pub async fn merge(
    directory: &Path,
    document_id: Ulid,
    target: &str,
    source: &str,
    message: String,
    occurred_at_ms: u64,
) -> std::io::Result<MergeOutcome> {
    let ancestor = async |first: &str, second: &str| {
        command(directory, &["merge-base", "--is-ancestor", first, second])
            .await
            .is_ok()
    };
    if ancestor(source, target).await {
        return Ok(MergeOutcome::UpToDate);
    }
    if ancestor(target, source).await {
        return Ok(MergeOutcome::FastForward);
    }
    let mut process = Command::new("git");
    process
        .current_dir(directory)
        .args([
            "merge-tree",
            "--write-tree",
            "-z",
            "--name-only",
            "--no-messages",
        ])
        .args([target, source])
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    let output = tokio::time::timeout(std::time::Duration::from_secs(300), process.output())
        .await
        .map_err(std::io::Error::other)??;
    // Exit status 1 reports conflicts; anything else is a failure.
    if !matches!(output.status.code(), Some(0 | 1)) {
        return Err(failed("Git merge failed"));
    }
    let mut fields = output.stdout.split(|byte| *byte == 0);
    let mut tree = std::str::from_utf8(fields.next().unwrap_or_default())
        .map_err(std::io::Error::other)?
        .trim()
        .to_string();
    let mut conflicts = std::collections::BTreeSet::new();
    for path in fields.take_while(|path| !path.is_empty()) {
        conflicts.insert(String::from_utf8(path.to_vec()).map_err(std::io::Error::other)?);
    }
    let base = crate::repo::merge_base(directory, target, source).await;
    if let Some(base) = &base {
        // Git joins edits of distant lines, but only a user can say whether they fit together.
        let mut both: Option<std::collections::BTreeSet<String>> = None;
        for (from, to) in [(base.as_str(), target), (base, source), (target, source)] {
            let changes = crate::repo::diff(directory, Some(from), to).await?;
            let paths = changes.into_iter().map(|change| change.path);
            both = Some(match both {
                Some(both) => paths.filter(|path| both.contains(path)).collect(),
                None => paths.filter(|path| !metadata(path)).collect(),
            });
        }
        conflicts.extend(both.into_iter().flatten());
    }
    let (resolvable, other): (Vec<String>, Vec<String>) =
        conflicts.into_iter().partition(|path| metadata(path));
    if !other.is_empty() {
        return Ok(MergeOutcome::Conflicts(other));
    }
    if !resolvable.is_empty() {
        // A plain RO-Crate keeps its whole graph in its RO-Crate file.
        let graph = match crate::rocrate::layout(directory, target).await? {
            Layout::Arc => metadata_file(directory, target).await,
            Layout::RoCrate => command(directory, &["show", &format!("{target}:{CRATE_FILE}")])
                .await
                .ok()
                .and_then(|bytes| String::from_utf8(bytes.to_vec()).ok()),
        };
        let (Some(base), Some(graph)) = (base, graph) else {
            return Ok(MergeOutcome::Conflicts(resolvable));
        };
        let merged = match merge_metadata(directory, (Some(&base), source), &graph, None).await? {
            Ok(merged) => merged.unwrap_or(graph),
            Err(error) => return Ok(MergeOutcome::Failed(error)),
        };
        let converted = (document_id, merged.as_str(), &[][..]);
        // The merged tree holds the data files of both sides.
        let (files, pointers) = match snapshot_files(directory, converted, Some(&tree)).await? {
            Ok(converted) => converted,
            Err(error) => return Ok(MergeOutcome::Failed(error)),
        };
        if let Some(resolved) = reconcile(directory, &tree, None, &files, &pointers).await? {
            tree = resolved;
        }
    }
    let parents = [target, source];
    let commit = commit_tree(directory, &tree, &parents, message, occurred_at_ms).await?;
    Ok(MergeOutcome::Merged(commit))
}

fn failed(error: &str) -> std::io::Error {
    std::io::Error::other(error.to_string())
}

/// Writes `base` (or an empty tree) with `files` replaced and `removed` paths dropped.
async fn write_tree(
    directory: &Path,
    base: Option<&str>,
    files: &Files,
    removed: &[String],
) -> std::io::Result<String> {
    let temporary = tempfile::tempdir_in(directory)?;
    let index = temporary.path().join("index");
    let git = |args: &[&str]| {
        let mut process = Command::new("git");
        process
            .current_dir(directory)
            .env("GIT_INDEX_FILE", &index)
            .args(args);
        process
    };
    if let Some(base) = base {
        exchange(git(&["read-tree", base]), Bytes::new(), false).await?;
    }
    // One process writes every blob instead of one process per file.
    let mut paths = Vec::new();
    for (position, (_, data)) in files.values().enumerate() {
        let path = temporary.path().join(format!("blob-{position}"));
        tokio::fs::write(&path, data).await?;
        paths.push(path.to_string_lossy().into_owned());
    }
    let oids = match paths.is_empty() {
        true => Bytes::new(),
        false => {
            let mut process = git(&["hash-object", "-w", "--no-filters"]);
            process.arg("--stdin-paths");
            exchange(process, format!("{}\n", paths.join("\n")).into(), false).await?
        }
    };
    let oids = std::str::from_utf8(&oids).map_err(std::io::Error::other)?;
    // Mode 0 removes a path; every change goes into the index in one process.
    let mut entries = Vec::new();
    for path in removed {
        entries.extend_from_slice(format!("0 {}\t{path}\0", "0".repeat(40)).as_bytes());
    }
    for ((path, (mode, _)), oid) in files.iter().zip(oids.lines()) {
        entries.extend_from_slice(format!("{mode} {}\t{path}\0", oid.trim()).as_bytes());
    }
    if oids.lines().count() != files.len() {
        return Err(std::io::Error::other("not every blob was written"));
    }
    if !entries.is_empty() {
        let process = git(&["update-index", "-z", "--index-info"]);
        exchange(process, entries.into(), false).await?;
    }
    let tree = exchange(git(&["write-tree"]), Bytes::new(), false).await?;
    Ok(std::str::from_utf8(&tree)
        .map_err(std::io::Error::other)?
        .trim()
        .to_string())
}

async fn commit_tree(
    directory: &Path,
    tree: &str,
    parents: &[&str],
    message: String,
    occurred_at_ms: u64,
) -> std::io::Result<String> {
    let mut process = Command::new("git");
    let date = format!("@{} +0000", occurred_at_ms / 1000);
    process
        .current_dir(directory)
        .args(["commit-tree", "--no-gpg-sign", tree])
        .env("GIT_AUTHOR_NAME", "Aruna")
        .env("GIT_COMMITTER_NAME", "Aruna")
        .env("GIT_AUTHOR_EMAIL", "git@aruna.local")
        .env("GIT_COMMITTER_EMAIL", "git@aruna.local")
        .env("GIT_AUTHOR_DATE", &date)
        .env("GIT_COMMITTER_DATE", &date);
    for parent in parents {
        process.args(["-p", parent]);
    }
    let commit = exchange(process, message.into(), false).await?;
    Ok(std::str::from_utf8(&commit)
        .map_err(std::io::Error::other)?
        .trim()
        .to_string())
}

fn workbook(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    name.starts_with("isa.") && name.ends_with(".xlsx")
}

/// The object an LFS pointer names, or the bytes a client committed without Git LFS.
fn content(file: &[u8]) -> LfsObject {
    LfsObject::from_pointer(file).unwrap_or_else(|| LfsObject {
        oid: (Hasher::new_with_bytes(file).to_map().get(HASH_SHA256))
            .map(hex::encode)
            .unwrap_or_default(),
        size: file.len() as u64,
    })
}

fn entities(value: &Value) -> Vec<String> {
    let mut graph: Vec<_> = value["@graph"]
        .as_array()
        .into_iter()
        .flatten()
        .map(Value::to_string)
        .collect();
    graph.sort();
    graph
}

/// Whether a file entity of a Git copy still names an Aruna object: those in the copy name a path.
fn names_object(entity: &Value) -> bool {
    let locations = text_values(entity.get("contentUrl"));
    let names = |id: &str| DataIdentity::read(id, &locations).is_aruna();
    is_file(entity) && entity["@id"].as_str().is_some_and(names)
}

/// Whether `files` lack a file of the `previous` snapshot that their dataset may still name: by
/// its path alone, or by an object nobody could read now.
async fn loses_file(directory: &Path, previous: &str, files: &Files) -> std::io::Result<bool> {
    let Some((_, dataset)) = files.get(CRATE_FILE) else {
        return Ok(false);
    };
    let dataset: Value = serde_json::from_slice(dataset)?;
    let entities = dataset["@graph"].as_array().into_iter().flatten();
    let missed = |entity: &Value| {
        let held = |path| files.contains_key::<String>(&path);
        names_object(entity) || is_file(entity) && !entity_path(entity).is_none_or(held)
    };
    if files.contains_key(INVESTIGATION) || !entities.into_iter().any(missed) {
        return Ok(false);
    }
    let written = crate::rocrate::pointer_files(directory, previous).await?;
    Ok(written.keys().any(|path| !files.contains_key(path)))
}

/// Brings graph changes onto a client-edited main without replacing equivalent client files.
/// Workbooks change only when their ISA meaning differs from the graph's generated ARC.
/// A file main still holds as the `previous` snapshot wrote it is no client file.
async fn reconcile(
    directory: &Path,
    main: &str,
    previous: Option<&str>,
    files: &Files,
    pointers: &std::collections::BTreeSet<String>,
) -> std::io::Result<Option<String>> {
    let (_, derived) = files
        .get("ro-crate-metadata.json")
        .ok_or_else(|| failed("ARC conversion omitted its RO-Crate"))?;
    let derived: Value = serde_json::from_slice(derived)?;
    // Plain RO-Crate files hold no workbooks, so client workbooks stay as they are.
    let plain = !files.contains_key(INVESTIGATION);
    let current = if plain {
        None
    } else {
        export(directory, main).await.ok()
    };
    let same = plain
        || current
            .as_ref()
            .and_then(|value| value.get("rocrate"))
            .is_some_and(|value| entities(value) == entities(&derived));
    let written = match previous {
        Some(previous) if plain => crate::rocrate::pointer_files(directory, previous).await?,
        _ => BTreeMap::new(),
    };
    let mut overlay = Files::new();
    for (path, entry) in files {
        let linked = plain && pointers.contains(path);
        let isa = !linked && (workbook(path) || path == "LICENSE");
        let derived = pointers.contains(path)
            || matches!(
                path.as_str(),
                "ro-crate-metadata.json" | "aruna-metadata.json"
            );
        if (isa && same) || !(isa || derived) {
            continue;
        }
        let existing = command(directory, &["show", &format!("{main}:{path}")])
            .await
            .ok();
        // A plain RO-Crate keeps its client files at the paths its entities name.
        if linked
            && let Some(held) = existing.as_deref().map(content)
            && (written.get(path) != Some(&held) || held == content(&entry.1))
        {
            continue;
        }
        if existing.as_deref() != Some(entry.1.as_slice()) {
            let mut entry = entry.clone();
            if linked {
                let tracked = command(
                    directory,
                    &["ls-tree", main, "--", &format!(":(literal){path}")],
                )
                .await?;
                // A file too large to read is a client's: Aruna wrote only a small pointer.
                if existing.is_none() && !tracked.is_empty() {
                    continue;
                }
                // A client may have made the replaced file executable.
                if tracked.starts_with(b"100755") {
                    entry.0 = "100755".into();
                }
            }
            overlay.insert(path.clone(), entry);
        }
    }
    if let Some((mode, generated)) = files.get(".gitattributes") {
        // Keep the client's rules after the missing generated ones, so the client's win.
        let existing = command(directory, &["show", &format!("{main}:.gitattributes")])
            .await
            .unwrap_or_default();
        let client = String::from_utf8_lossy(&existing).into_owned();
        let known: std::collections::BTreeSet<&str> = client.lines().collect();
        let mut merged = String::new();
        for line in String::from_utf8_lossy(generated).lines() {
            if !known.contains(line) {
                merged.push_str(line);
                merged.push('\n');
            }
        }
        merged.push_str(&client);
        if merged.as_bytes() != existing.as_ref() {
            overlay.insert(".gitattributes".into(), (mode.clone(), merged.into_bytes()));
        }
    }
    let mut removed = Vec::new();
    // A plain snapshot onto an ARC main drops the ISA workbooks and the ARC graph file.
    let switching = plain && crate::rocrate::layout(directory, main).await? == Layout::Arc;
    if !same || switching {
        let listing = command(directory, &["ls-tree", "-r", "-z", "--name-only", main]).await?;
        for path in listing.split(|byte| *byte == 0) {
            let path = std::str::from_utf8(path).map_err(std::io::Error::other)?;
            let generated = workbook(path) || (switching && path == ARUNA_FILE);
            if generated && !path.is_empty() && !files.contains_key(path) {
                removed.push(path.to_string());
            }
        }
    }
    if switching {
        // ARC pointers to objects the plain copy now places elsewhere would become extra files.
        let placed: std::collections::BTreeSet<String> = pointers
            .iter()
            .filter_map(|path| LfsObject::from_pointer(&files.get(path)?.1))
            .map(|object| object.oid)
            .collect();
        for (path, object) in crate::rocrate::pointer_files(directory, main).await? {
            if placed.contains(&object.oid) && !files.contains_key(&path) {
                removed.push(path);
            }
        }
    }
    // A file taken out of the dataset leaves main too, unless a client changed it. An entity still
    // naming a stored object is one nobody could read now, so nothing counts as taken out then.
    let unread = (derived["@graph"].as_array().into_iter().flatten()).any(names_object);
    // The pointers of an ARC snapshot may be a client's.
    let arc = match previous {
        Some(previous) if !written.is_empty() => {
            crate::rocrate::layout(directory, previous).await? == Layout::Arc
        }
        _ => false,
    };
    // An imported dataset names a file of main by its path alone.
    let named: Pointers = (derived["@graph"].as_array().into_iter().flatten())
        .filter(|entity| is_file(entity))
        .filter_map(entity_path)
        .collect();
    for (path, object) in written.iter().filter(|_| !unread && !arc) {
        if files.contains_key(path) || removed.contains(path) || named.contains(path) {
            continue;
        }
        let existing = command(directory, &["show", &format!("{main}:{path}")])
            .await
            .ok();
        if existing.as_deref().map(content).as_ref() == Some(object) {
            removed.push(path.clone());
        }
    }
    if overlay.is_empty() && removed.is_empty() {
        return Ok(None);
    }
    write_tree(directory, Some(main), &overlay, &removed)
        .await
        .map(Some)
}

/// Converts the snapshot's metadata into ARC files. Data files the metadata needs come
/// from `base`. Unrepresentable metadata is an `Err` value.
async fn arc_files(
    directory: &Path,
    source: (Ulid, &str, &[LinkedObject]),
    base: Option<&str>,
) -> std::io::Result<Result<(Files, Pointers), String>> {
    let (document_id, jsonld, objects) = source;
    let objects: serde_json::Map<String, Value> = objects
        .iter()
        .map(|linked| {
            let object = &linked.object;
            let target = json!({"oid": object.sha256, "size": object.size, "key": object.key});
            (linked.entity.clone(), target)
        })
        .collect();
    let conversion = convert(
        json!({"mode":"generate", "document_id":document_id.to_string(),
        "jsonld":jsonld, "objects": objects}),
    )
    .await?;
    let pointers: Pointers = conversion["pointers"]
        .as_object()
        .map(|pointers| pointers.keys().cloned().collect())
        .unwrap_or_default();
    if let Some(error) = conversion["error"].as_str() {
        return Ok(Err(error.into()));
    }
    let mut files = Files::new();
    for (path, content) in conversion["files"]
        .as_object()
        .ok_or_else(|| failed("ARC conversion omitted files"))?
    {
        let data = STANDARD
            .decode(content.as_str().ok_or_else(|| failed("invalid ARC file"))?)
            .map_err(std::io::Error::other)?;
        files.insert(path.clone(), ("100644".into(), data));
    }
    for path in [CRATE_FILE, ARUNA_FILE] {
        if let Some((_, data)) = files.get_mut(path) {
            let value: Value = serde_json::from_slice(data)?;
            *data = metadata_text(&value);
        }
    }
    let mut total: usize = files.values().map(|(_, data)| data.len()).sum();
    for path in conversion["required"].as_array().into_iter().flatten() {
        let path = path
            .as_str()
            .ok_or_else(|| failed("invalid ARC data path"))?;
        if files.contains_key(path) {
            continue;
        }
        let data = match base {
            Some(base) => command(directory, &["show", &format!("{base}:{path}")])
                .await
                .ok(),
            None => None,
        };
        let (Some(base), Some(data)) = (base, data) else {
            return Ok(Err(
                "Referenced ARC data is missing; upload it through native Git/LFS".into(),
            ));
        };
        total = total.saturating_add(data.len());
        if total > MAX_GIT_BYTES / 2 || files.len() >= 9999 {
            return Ok(Err(
                "ARC Git files exceed limit; use LFS for large data".into()
            ));
        }
        let entry = command(
            directory,
            &["ls-tree", base, "--", &format!(":(literal){path}")],
        )
        .await?;
        let entry = std::str::from_utf8(&entry).map_err(std::io::Error::other)?;
        let mode = entry.split_whitespace().next().unwrap_or("");
        if !matches!(mode, "100644" | "100755") {
            return Err(failed("unsupported ARC data mode"));
        }
        files.insert(path.to_string(), (mode.to_string(), data.to_vec()));
    }
    Ok(Ok((files, pointers)))
}

/// Snapshot files in the layout the metadata asks for. Metadata marked as an ARC that cannot
/// become one falls back to a plain RO-Crate unless `base` is an ARC already.
async fn snapshot_files(
    directory: &Path,
    source: (Ulid, &str, &[LinkedObject]),
    base: Option<&str>,
) -> std::io::Result<Result<(Files, Pointers), String>> {
    let (_, jsonld, objects) = source;
    // Every layout adds at least two metadata files to the linked ones.
    if let Err(error) = within_limit(objects.len() + 2) {
        return Ok(Err(error));
    }
    let value: Value = serde_json::from_str(jsonld)?;
    if metadata_layout(&value) == Layout::RoCrate {
        return crate::rocrate::files(jsonld, objects).map(Ok);
    }
    let layout = match base {
        Some(base) => Some(crate::rocrate::layout(directory, base).await?),
        None => None,
    };
    Ok(match (arc_files(directory, source, base).await?, layout) {
        (Err(error), None | Some(Layout::RoCrate)) => {
            tracing::info!(%error, "Metadata is not an ARC; the snapshot is a plain RO-Crate");
            Ok(crate::rocrate::files(jsonld, objects)?)
        }
        (converted, _) => converted,
    })
}

/// The new commit, or an `Err` value when it has too many files, those of clients included.
async fn pushable(directory: &Path, commit: String) -> std::io::Result<Result<String, String>> {
    let listing = command(directory, &["ls-tree", "-r", "-z", "--name-only", &commit]).await?;
    let paths = listing.iter().filter(|byte| **byte == 0).count();
    Ok(within_limit(paths).map(|()| commit))
}

fn within_limit(paths: usize) -> Result<(), String> {
    if paths > MAX_PATHS {
        return Err(format!(
            "a Git repository holds at most {MAX_PATHS} files, but this dataset needs {paths}"
        ));
    }
    Ok(())
}

/// The author's message, or the default one, followed by the revision `trailer`.
fn snapshot_message(message: Option<&str>, trailer: &str) -> String {
    let subject = message.unwrap_or("feat: capture Aruna metadata");
    format!("{subject}{trailer}")
}

async fn metadata_file(directory: &Path, revision: &str) -> Option<String> {
    let bytes = command(
        directory,
        &["show", &format!("{revision}:aruna-metadata.json")],
    )
    .await
    .ok()?;
    String::from_utf8(bytes.to_vec()).ok()
}

fn metadata(path: &str) -> bool {
    workbook(path) || matches!(path, "ro-crate-metadata.json" | "aruna-metadata.json")
}

#[cfg(test)]
mod tests {
    use super::snapshot_message;

    #[test]
    fn keeps_default_message() {
        let trailer = "\n\nAruna-Revision: 01M\n";
        assert_eq!(
            snapshot_message(None, trailer),
            "feat: capture Aruna metadata\n\nAruna-Revision: 01M\n"
        );
    }

    #[test]
    fn uses_author_message() {
        let trailer = "\n\nAruna-Revision: 01M\n";
        assert_eq!(
            snapshot_message(Some("Add run 42\n\nNew LC-MS data"), trailer),
            "Add run 42\n\nNew LC-MS data\n\nAruna-Revision: 01M\n"
        );
    }
}
