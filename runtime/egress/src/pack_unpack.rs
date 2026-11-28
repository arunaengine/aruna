//! Unpacks a fetched Git packfile offline inside an isolated bare repository without ever
//! creating a working tree, running hooks, or following symlinks.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::path::Path;
use std::process::Stdio;

use aruna_core::outbound::{GitFetchError, GitFetchResult, GitFetchedFile};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

/// Maximum bytes read from `git ls-tree` output.
const MAX_TREE_BYTES: usize = 8 * 1024 * 1024;
/// Maximum bytes kept from git stderr for error diagnostics.
const MAX_STDERR_BYTES: usize = 64 * 1024;
/// Extra framing overhead per entry in `git cat-file --batch` stdout.
const BATCH_HEADER_PAD: usize = 128;

/// Validates and normalizes an optional relative path inside the repository tree.
pub(crate) fn check_subpath(raw: Option<&str>) -> Result<Option<String>, GitFetchError> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let trimmed = raw.trim_matches('/');
    if trimmed.is_empty() || raw.starts_with('/') || raw.contains('\\') || raw.contains('\0') {
        return Err(GitFetchError::Invalid("the Git path is not valid".into()));
    }
    for part in trimmed.split('/') {
        if part.is_empty() || part == "." || part == ".." {
            return Err(GitFetchError::Invalid("the Git path is not valid".into()));
        }
    }
    Ok(Some(trimmed.to_owned()))
}

fn git_cmd(dir: &Path) -> Command {
    let mut cmd = Command::new("git");
    cmd.env_clear();
    if let Ok(path) = std::env::var("PATH") {
        cmd.env("PATH", path);
    }
    cmd.env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_ALLOW_PROTOCOL", "")
        .arg("--git-dir")
        .arg(dir)
        .kill_on_drop(true);
    cmd
}

async fn read_capped<R: AsyncRead + Unpin>(
    mut reader: R,
    limit: usize,
    fail_over: bool,
) -> Result<Vec<u8>, GitFetchError> {
    let mut out = Vec::new();
    let mut buf = [0u8; 16 * 1024];
    loop {
        let read = reader
            .read(&mut buf)
            .await
            .map_err(|error| GitFetchError::Unavailable(format!("git output read: {error}")))?;
        if read == 0 {
            return Ok(out);
        }
        if out.len() + read > limit {
            if fail_over {
                return Err(GitFetchError::Invalid(format!(
                    "git output exceeded limit of {limit} bytes"
                )));
            }
            let keep = limit.saturating_sub(out.len());
            out.extend_from_slice(&buf[..keep]);
            continue;
        }
        out.extend_from_slice(&buf[..read]);
    }
}

async fn run_git(
    dir: &Path,
    args: &[&str],
    stdin_data: Option<&[u8]>,
    max_stdout: usize,
) -> Result<Vec<u8>, GitFetchError> {
    let mut cmd = git_cmd(dir);
    cmd.args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(match stdin_data {
            Some(_) => Stdio::piped(),
            None => Stdio::null(),
        });
    let mut child = cmd
        .spawn()
        .map_err(|error| GitFetchError::Unavailable(format!("git binary unavailable: {error}")))?;
    let stdin = child.stdin.take();
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| GitFetchError::Unavailable("missing git stdout".into()))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| GitFetchError::Unavailable("missing git stderr".into()))?;
    // Write stdin and drain stdout/stderr concurrently to avoid pipe deadlocks.
    let write_fut = async move {
        if let (Some(mut writer), Some(bytes)) = (stdin, stdin_data) {
            let _ = writer.write_all(bytes).await;
            let _ = writer.shutdown().await;
        }
    };
    let ((), out_res, err_res) = tokio::join!(
        write_fut,
        read_capped(stdout, max_stdout, true),
        read_capped(stderr, MAX_STDERR_BYTES, false),
    );
    match out_res {
        Ok(out) => {
            let status = child.wait().await.map_err(|error| {
                GitFetchError::Unavailable(format!("git process failed: {error}"))
            })?;
            if !status.success() {
                let err_bytes = err_res.unwrap_or_default();
                let stderr = String::from_utf8_lossy(&err_bytes).trim().to_owned();
                return Err(GitFetchError::Invalid(format!("git failed: {stderr}")));
            }
            Ok(out)
        }
        Err(error) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            Err(error)
        }
    }
}

struct TreeEntry {
    oid: String,
    path: String,
    executable: bool,
    size: u64,
}

/// Indexes `pack` into a temporary bare repository and reads regular files from `oid`/`subpath`.
pub(crate) async fn extract_pack(
    pack: &[u8],
    shallows: &[String],
    oid: &str,
    subpath: Option<&str>,
    max_files: usize,
    max_bytes: u64,
) -> Result<GitFetchResult, GitFetchError> {
    let temp = tempfile::tempdir()
        .map_err(|error| GitFetchError::Unavailable(format!("tempdir failed: {error}")))?;
    let dir = temp.path();
    let init_args: &[&str] = match oid.len() {
        64 => &["init", "--bare", "--quiet", "--object-format=sha256"],
        _ => &["init", "--bare", "--quiet"],
    };
    run_git(dir, init_args, None, 4096).await?;
    if !shallows.is_empty() {
        let mut content = shallows.join("\n");
        content.push('\n');
        tokio::fs::write(dir.join("shallow"), content)
            .await
            .map_err(|error| GitFetchError::Unavailable(format!("shallow file failed: {error}")))?;
    }
    run_git(
        dir,
        &["index-pack", "--stdin", "--strict"],
        Some(pack),
        4096,
    )
    .await?;
    let commit_spec = format!("{oid}^{{commit}}");
    let commit_raw = run_git(dir, &["rev-parse", "--verify", &commit_spec], None, 256).await?;
    let commit = String::from_utf8_lossy(&commit_raw).trim().to_owned();
    let tree_spec = match subpath {
        Some(sub) => format!("{commit}:{sub}"),
        None => format!("{commit}^{{tree}}"),
    };
    let tree_raw = run_git(dir, &["rev-parse", "--verify", &tree_spec], None, 256)
        .await
        .map_err(|_| GitFetchError::Invalid("requested Git path was not found".into()))?;
    let tree = String::from_utf8_lossy(&tree_raw).trim().to_owned();
    if subpath.is_some() {
        let kind_raw = run_git(dir, &["cat-file", "-t", &tree], None, 64).await?;
        if String::from_utf8_lossy(&kind_raw).trim() != "tree" {
            return Err(GitFetchError::Invalid(
                "requested Git path is not a directory".into(),
            ));
        }
    }
    let listing = run_git(
        dir,
        &["ls-tree", "-r", "-l", "-z", &tree],
        None,
        MAX_TREE_BYTES,
    )
    .await?;
    let entries = parse_tree(&listing, max_files, max_bytes)?;
    if entries.is_empty() {
        return Err(GitFetchError::Invalid(
            "no regular files found in the Git repository path".into(),
        ));
    }
    let files = read_blobs(dir, &entries, max_bytes).await?;
    Ok(GitFetchResult { commit, files })
}

fn parse_tree(
    listing: &[u8],
    max_files: usize,
    max_bytes: u64,
) -> Result<Vec<TreeEntry>, GitFetchError> {
    let mut entries = Vec::new();
    let mut total_bytes: u64 = 0;
    for record in listing.split(|byte| *byte == 0) {
        if record.is_empty() {
            continue;
        }
        let Some(tab) = record.iter().position(|byte| *byte == b'\t') else {
            return Err(GitFetchError::Invalid("malformed git ls-tree entry".into()));
        };
        let meta = std::str::from_utf8(&record[..tab])
            .map_err(|_| GitFetchError::Invalid("non-UTF-8 git ls-tree metadata".into()))?;
        let path = std::str::from_utf8(&record[tab + 1..])
            .map_err(|_| GitFetchError::Invalid("non-UTF-8 file path in Git tree".into()))?;
        let parts: Vec<&str> = meta.split_whitespace().collect();
        if parts.len() < 4 {
            return Err(GitFetchError::Invalid("short git ls-tree entry".into()));
        }
        let (mode, kind, oid, size_text) = (parts[0], parts[1], parts[2], parts[3]);
        // Skip symlinks (120000), submodules (160000), and any non-blob entries.
        let executable = match (mode, kind) {
            ("100644", "blob") => false,
            ("100755", "blob") => true,
            _ => continue,
        };
        check_subpath(Some(path))?;
        let size: u64 = size_text
            .parse()
            .map_err(|_| GitFetchError::Invalid("invalid blob size in Git tree".into()))?;
        if entries.len() + 1 > max_files {
            return Err(GitFetchError::Invalid(format!(
                "Git repository exceeds the limit of {max_files} files"
            )));
        }
        total_bytes = total_bytes.saturating_add(size);
        if total_bytes > max_bytes {
            return Err(GitFetchError::Invalid(format!(
                "Git files exceed the limit of {max_bytes} bytes"
            )));
        }
        entries.push(TreeEntry {
            oid: oid.to_owned(),
            path: path.to_owned(),
            executable,
            size,
        });
    }
    entries.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(entries)
}

async fn read_blobs(
    dir: &Path,
    entries: &[TreeEntry],
    max_bytes: u64,
) -> Result<Vec<GitFetchedFile>, GitFetchError> {
    let mut batch_in = String::new();
    for entry in entries {
        batch_in.push_str(&entry.oid);
        batch_in.push('\n');
    }
    let max_stdout = usize::try_from(max_bytes)
        .unwrap_or(usize::MAX)
        .saturating_add(entries.len().saturating_mul(BATCH_HEADER_PAD));
    let raw = run_git(
        dir,
        &["cat-file", "--batch"],
        Some(batch_in.as_bytes()),
        max_stdout,
    )
    .await?;
    let mut cursor = raw.as_slice();
    let mut total_bytes: u64 = 0;
    let mut files = Vec::with_capacity(entries.len());
    for entry in entries {
        let Some(nl) = cursor.iter().position(|byte| *byte == b'\n') else {
            return Err(GitFetchError::Invalid(
                "truncated git cat-file header".into(),
            ));
        };
        let header = std::str::from_utf8(&cursor[..nl])
            .map_err(|_| GitFetchError::Invalid("non-UTF-8 git cat-file header".into()))?;
        cursor = &cursor[nl + 1..];
        let parts: Vec<&str> = header.split_whitespace().collect();
        if parts.len() != 3 || parts[1] != "blob" {
            return Err(GitFetchError::Invalid(
                "missing blob in Git packfile".into(),
            ));
        }
        let size: usize = parts[2]
            .parse()
            .map_err(|_| GitFetchError::Invalid("invalid blob length".into()))?;
        if size as u64 != entry.size || cursor.len() < size + 1 {
            return Err(GitFetchError::Invalid(
                "truncated blob body in Git packfile".into(),
            ));
        }
        total_bytes = total_bytes.saturating_add(size as u64);
        if total_bytes > max_bytes {
            return Err(GitFetchError::Invalid(format!(
                "Git files exceed the limit of {max_bytes} bytes"
            )));
        }
        let content = cursor[..size].to_vec();
        cursor = &cursor[size + 1..];
        files.push(GitFetchedFile {
            path: entry.path.clone(),
            content,
            executable: entry.executable,
        });
    }
    Ok(files)
}
