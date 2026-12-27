//! Validates received ARC, RO-Crate and LFS content, then merges main into metadata before
//! refs move.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::git::command;
use aruna_core::extra_roots::ExtraRoots;
use aruna_core::git::{LfsObject, PushRequest, RefUpdate, ZERO_OID, encode_push, refs_clash};
use aruna_core::repo_layout::{Layout, name_planned};
use aruna_core::structs::storage::dataset_location::DatasetLocation;
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashSet};
use std::path::Path;
use tokio::io::AsyncReadExt;

fn invalid() -> std::io::Error {
    std::io::Error::other("invalid ARC or missing LFS content")
}

/// Runs the hook; its calls to the node's own API trust `roots` beside the system list.
pub async fn validate(roots: &ExtraRoots) -> std::io::Result<()> {
    let mut input = String::new();
    tokio::io::stdin()
        .take(65537)
        .read_to_string(&mut input)
        .await?;
    if input.len() > 65536 {
        return Err(invalid());
    }
    let directory = Path::new(".");
    let mut revisions = BTreeSet::new();
    let mut main = None;
    let mut updates = Vec::new();
    for update in input.lines() {
        let parts: Vec<_> = update.split_whitespace().collect();
        if parts.len() != 3
            || !(parts[2].starts_with("refs/heads/") || parts[2].starts_with("refs/tags/"))
            || parts[2] == "refs/heads/aruna"
            || parts[2].starts_with("refs/heads/aruna/")
        {
            return Err(invalid());
        }
        updates.push(RefUpdate {
            name: parts[2].to_string(),
            old: parts[0].to_string(),
            new: parts[1].to_string(),
        });
        if parts[1].bytes().all(|byte| byte == b'0') {
            if parts[2] == "refs/heads/main" {
                return Err(std::io::Error::other("the main branch cannot be deleted"));
            }
            continue;
        }
        if parts[2].starts_with("refs/tags/")
            && parts[0] != parts[1]
            && !parts[0].bytes().all(|byte| byte == b'0')
        {
            return Err(invalid());
        }
        let commit = command(
            directory,
            &["rev-parse", "--verify", &format!("{}^{{commit}}", parts[1])],
        )
        .await?;
        let commit = String::from_utf8(commit.to_vec())
            .map_err(|_| invalid())?
            .trim()
            .to_string();
        if parts[2] == "refs/heads/main" {
            main = Some((parts[0].to_string(), commit.clone()));
        }
        revisions.insert(commit);
        let commits = command(
            directory,
            &["rev-list", "--max-count=129", parts[1], "--not", "--all"],
        )
        .await?;
        revisions.extend(
            String::from_utf8(commits.to_vec())
                .map_err(|_| invalid())?
                .lines()
                .map(str::to_owned),
        );
        if revisions.len() > 128 {
            return Err(invalid());
        }
    }
    let mut objects = Vec::new();
    for revision in revisions {
        let entries = command(directory, &["ls-tree", "-rlz", &revision]).await?;
        let mut paths = HashSet::new();
        for entry in entries
            .split(|byte| *byte == 0)
            .filter(|entry| !entry.is_empty())
        {
            if paths.len() >= crate::arc::MAX_PATHS {
                return Err(invalid());
            }
            let entry = std::str::from_utf8(entry).map_err(|_| invalid())?;
            let (header, path) = entry.split_once('\t').ok_or_else(invalid)?;
            let fields: Vec<_> = header.split_whitespace().collect();
            if fields.len() != 4 || fields[1] != "blob" || !matches!(fields[0], "100644" | "100755")
            {
                return Err(invalid());
            }
            if path == ".lfsconfig" || path.split('/').any(|part| matches!(part, ".." | ".git")) {
                return Err(invalid());
            }
            paths.insert(path.to_string());
            let size: u64 = fields[3].parse().map_err(|_| invalid())?;
            if size <= 1024 {
                let bytes = command(directory, &["cat-file", "blob", fields[2]]).await?;
                if bytes.starts_with(b"version https://git-lfs.github.com/spec/") {
                    let text = std::str::from_utf8(&bytes).map_err(|_| invalid())?;
                    let lines: Vec<_> = text.lines().collect();
                    if lines.len() != 3 || lines[0] != "version https://git-lfs.github.com/spec/v1"
                    {
                        return Err(invalid());
                    }
                    let object = LfsObject {
                        oid: lines[1]
                            .strip_prefix("oid sha256:")
                            .ok_or_else(invalid)?
                            .to_string(),
                        size: lines[2]
                            .strip_prefix("size ")
                            .ok_or_else(invalid)?
                            .parse()
                            .map_err(|_| invalid())?,
                    };
                    if !object.valid() {
                        return Err(invalid());
                    }
                    objects.push(object);
                }
            }
        }
        if Layout::detect(paths.iter().map(String::as_str)) == Layout::RoCrate {
            crate::rocrate::check(directory, &revision).await?;
        } else {
            let converted = crate::arc::export(directory, &revision).await?;
            if let Some(error) = converted["error"].as_str() {
                return Err(std::io::Error::other(error.to_string()));
            }
            if converted.get("rocrate").is_none() {
                return Err(invalid());
            }
            let workbook = command(
                directory,
                &["show", &format!("{revision}:isa.investigation.xlsx")],
            )
            .await?;
            if !workbook.starts_with(b"PK\x03\x04") {
                return Err(invalid());
            }
            for path in &paths {
                let parts: Vec<_> = path.split('/').collect();
                if parts.len() < 3 {
                    continue;
                }
                let metadata = match parts[0] {
                    "studies" => "isa.study.xlsx",
                    "assays" => "isa.assay.xlsx",
                    "workflows" => "workflow.cwl",
                    "runs" => "run.cwl",
                    _ => continue,
                };
                if !paths.contains(&format!("{}/{}/{metadata}", parts[0], parts[1])) {
                    return Err(invalid());
                }
            }
        }
    }
    for update in &updates {
        let moves = update.old != ZERO_OID && update.new != ZERO_OID;
        if moves && update.name.starts_with("refs/heads/") {
            crate::rocrate::kept(directory, &update.old, &update.new).await?;
        }
    }
    let url = std::env::var("ARUNA_GIT_LFS_URL").map_err(|_| invalid())?;
    let token = std::env::var("ARUNA_GIT_TOKEN").map_err(|_| invalid())?;
    objects.sort_by(|left, right| left.oid.cmp(&right.oid));
    objects.dedup();
    for chunk in objects.chunks(100) {
        let body = json!({"operation": "upload", "recorded": true, "objects": chunk});
        let body = serde_json::to_vec(&body).map_err(std::io::Error::other)?;
        let bytes = crate::git::lfs_exchange(&url, &token, body, roots).await?;
        let response: Value = serde_json::from_slice(&bytes).map_err(std::io::Error::other)?;
        let returned = response["objects"].as_array().ok_or_else(invalid)?;
        if returned.len() != chunk.len()
            || returned.iter().zip(chunk).any(|(value, expected)| {
                value.get("error").is_some()
                    || value.get("actions").is_some()
                    || value["oid"].as_str() != Some(&expected.oid)
                    || value["size"].as_u64() != Some(expected.size)
            })
        {
            return Err(invalid());
        }
    }
    current(directory, &updates).await?;
    let paths = changed(directory, &updates).await?;
    unlocked(&url, &paths, &token, roots).await?;
    // The node applies pushed metadata after it recorded the push; checking here keeps a
    // push whose metadata cannot merge from being accepted at all.
    let graph = match main {
        Some((old, new)) => mergeable(directory, &old, &new, &token, roots).await?,
        None => None,
    };
    let request = PushRequest {
        refs: updates,
        lfs: objects.into_iter().map(|object| object.oid).collect(),
        paths,
        graph,
    };
    publish(directory, request, &token, roots).await
}

/// Refuses every update Git would refuse after this hook, before anything is published: an
/// old value that moved, a branch update that does not fast-forward, and a new name that
/// clashes with an existing one, such as `draft` next to `draft/sub`.
async fn current(directory: &Path, updates: &[RefUpdate]) -> std::io::Result<()> {
    let listing = command(directory, &["for-each-ref", "--format=%(refname)"]).await?;
    let existing = String::from_utf8(listing.to_vec()).map_err(|_| invalid())?;
    for update in updates {
        let created = update.old == ZERO_OID && update.new != ZERO_OID;
        let clash = existing
            .lines()
            .chain(
                updates
                    .iter()
                    .filter(|other| other.new != ZERO_OID)
                    .map(|other| other.name.as_str()),
            )
            .find(|other| refs_clash(other, &update.name));
        if let (true, Some(other)) = (created, clash) {
            return Err(std::io::Error::other(format!(
                "{} clashes with {other}",
                update.name
            )));
        }
        let moves = update.old != ZERO_OID && update.new != ZERO_OID;
        if moves && update.name.starts_with("refs/heads/") {
            let arguments = [
                "merge-base",
                "--is-ancestor",
                update.old.as_str(),
                update.new.as_str(),
            ];
            if command(directory, &arguments).await.is_err() {
                return Err(std::io::Error::other(format!(
                    "{} does not fast-forward; fetch and merge first",
                    update.name
                )));
            }
        }
        let arguments = ["rev-parse", "--verify", "--quiet", update.name.as_str()];
        let found = match command(directory, &arguments).await {
            Ok(oid) => String::from_utf8(oid.to_vec()).map_err(|_| invalid())?,
            Err(_) => ZERO_OID.to_string(),
        };
        if found.trim() != update.old {
            return Err(std::io::Error::other(format!(
                "{} moved on the server; fetch and push again",
                update.name
            )));
        }
    }
    Ok(())
}

/// Refuses early when another user locks a changed file, before metadata is merged.
async fn unlocked(
    lfs_url: &str,
    paths: &[String],
    token: &str,
    roots: &ExtraRoots,
) -> std::io::Result<()> {
    if paths.is_empty() {
        return Ok(());
    }
    let url = lfs_url.replace("/objects/batch", "/locks/verify");
    let body = serde_json::to_vec(&json!({})).map_err(std::io::Error::other)?;
    let body = Some(("application/vnd.git-lfs+json", body));
    let reply = crate::git::metadata_request(&url, token, body, roots).await?;
    let reply: Value = serde_json::from_slice(&reply)?;
    let paths: BTreeSet<&str> = paths.iter().map(String::as_str).collect();
    for lock in reply["theirs"].as_array().into_iter().flatten() {
        if let Some(path) = lock["path"].as_str()
            && paths.contains(path)
        {
            return Err(std::io::Error::other(format!(
                "{path} is locked by another user"
            )));
        }
    }
    Ok(())
}

/// Files that the updates change, for LFS lock checks.
async fn changed(directory: &Path, updates: &[RefUpdate]) -> std::io::Result<Vec<String>> {
    let mut paths = BTreeSet::new();
    for update in updates.iter().filter(|update| update.new != ZERO_OID) {
        let listing = if update.old == ZERO_OID {
            // A new branch or tag changes only files in commits no existing ref contains.
            let arguments = [
                "log",
                "-z",
                "--name-only",
                "--format=",
                &update.new,
                "--not",
                "--all",
            ];
            match command(directory, &arguments).await {
                Ok(listing) => listing,
                Err(_) => continue,
            }
        } else {
            let range = [update.old.as_str(), update.new.as_str()];
            let arguments = [
                "diff",
                "--name-only",
                "-z",
                "--no-renames",
                range[0],
                range[1],
            ];
            match command(directory, &arguments).await {
                Ok(listing) => listing,
                // Tags may name non-commit objects; they carry no file changes to check.
                Err(_) => continue,
            }
        };
        for path in listing
            .split(|byte| *byte == 0)
            .filter(|path| !path.is_empty())
        {
            paths.insert(String::from_utf8(path.to_vec()).map_err(|_| invalid())?);
            if paths.len() > 100_000 {
                return Err(invalid());
            }
        }
    }
    Ok(paths.into_iter().collect())
}

/// Stores the pushed objects and publishes the ref updates as a replicated record. Git
/// moves the refs only after this succeeds; a refusal, such as a lock, rejects the push.
async fn publish(
    directory: &Path,
    request: PushRequest,
    token: &str,
    roots: &ExtraRoots,
) -> std::io::Result<()> {
    let url = std::env::var("ARUNA_GIT_METADATA_URL").map_err(|_| invalid())?;
    let include: Vec<String> = (request.refs)
        .iter()
        .filter(|update| update.new != ZERO_OID)
        .map(|update| update.new.clone())
        .collect();
    let pack = if include.is_empty() {
        bytes::Bytes::new()
    } else {
        let existing: Vec<String> = crate::repo::refs(directory).await?.into_values().collect();
        crate::repo::pack(directory, &include, &existing).await?
    };
    let body = encode_push(&request, &pack).ok_or_else(invalid)?;
    crate::git::metadata_request(
        &format!("{url}/git/push"),
        token,
        Some(("application/x-aruna-git-push", body)),
        roots,
    )
    .await
    .map(|_| ())
}

/// Checks that the metadata edits on main, ISA and `aruna-metadata.json` for an ARC or
/// `ro-crate-metadata.json` for a plain RO-Crate, merge into the document, and answers the
/// document they make when they change it.
async fn mergeable(
    directory: &Path,
    old: &str,
    new: &str,
    token: &str,
    roots: &ExtraRoots,
) -> std::io::Result<Option<String>> {
    let url = std::env::var("ARUNA_GIT_METADATA_URL").map_err(|_| invalid())?;
    let fetch = async |path: &str| -> std::io::Result<Value> {
        let bytes =
            crate::git::metadata_request(&format!("{url}{path}"), token, None, roots).await?;
        Ok(serde_json::from_slice::<Value>(&bytes)?)
    };
    // The full view still answers when the raw view cannot, such as past its event replay budget.
    let current = match fetch("/rocrate?view=raw").await {
        Ok(mut view) => view["raw"].take(),
        Err(_) => fetch("/rocrate").await?["rocrate"].take(),
    };
    let old = (!old.bytes().all(|byte| byte == b'0')).then_some(old);
    let graph = serde_json::to_string(&current)?;
    let location: DatasetLocation = serde_json::from_value(fetch("/storage-location").await?)?;
    let merged = crate::arc::merge_metadata(directory, (old, new), &graph, Some(&location)).await?;
    let Some(merged) = merged.map_err(std::io::Error::other)? else {
        return Ok(None);
    };
    if crate::rocrate::layout(directory, new).await? != Layout::RoCrate {
        return Ok(Some(merged));
    }
    // The node stores and names the files only after the push, so it judges their planned names.
    let paths = async |from| -> std::io::Result<BTreeSet<String>> {
        let changes = crate::repo::diff(directory, from, new).await?;
        Ok(changes.into_iter().map(|change| change.path).collect())
    };
    let (files, changed) = (paths(None).await?, paths(old).await?);
    let mut value = serde_json::from_str(&merged)?;
    name_planned(&mut value, (&files, &changed), &location);
    Ok(Some(value.to_string()))
}
