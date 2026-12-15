//! Tests the sync plan against fixed local files and a fake remote listing.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use std::collections::HashMap;

fn local(path: &str, size: u64) -> LocalFile {
    LocalFile {
        path: path.into(),
        size,
    }
}

fn remote(path: &str, size: u64, blake3: Option<&str>) -> RemoteFile {
    RemoteFile {
        path: path.into(),
        size,
        blake3: blake3.map(Into::into),
    }
}

fn digests(known: &[(&str, &str)]) -> HashMap<String, String> {
    known
        .iter()
        .map(|(path, hash)| (path.to_string(), hash.to_string()))
        .collect()
}

#[test]
fn plans_upload_changes() {
    let local_files = vec![
        local("a.txt", 3),
        local("b.txt", 4),
        local("c.txt", 5),
        local("d.txt", 6),
        local("e.txt", 7),
    ];
    let remote_files = vec![
        remote("b.txt", 9, Some("x")),
        remote("c.txt", 5, Some("same")),
        remote("d.txt", 6, Some("old")),
        remote("e.txt", 7, None),
        remote("gone.txt", 1, Some("y")),
    ];
    let known = digests(&[("c.txt", "SAME"), ("d.txt", "new")]);
    let mut read = Vec::new();
    let plan = plan(Direction::Upload, &local_files, &remote_files, |path| {
        read.push(path.to_string());
        Ok(known[path].clone())
    })
    .unwrap();
    let reasons: Vec<(&str, Reason)> = plan
        .transfers
        .iter()
        .map(|transfer| (transfer.path.as_str(), transfer.reason))
        .collect();
    assert_eq!(
        reasons,
        vec![
            ("a.txt", Reason::Missing),
            ("b.txt", Reason::Size),
            ("d.txt", Reason::Checksum),
        ]
    );
    assert_eq!(plan.same, 1);
    assert_eq!(plan.unverified, vec!["e.txt".to_string()]);
    assert_eq!(plan.extra, vec!["gone.txt".to_string()]);
    assert_eq!(plan.bytes(), 3 + 4 + 6);
    // Only equal sizes with a remote digest are hashed.
    assert_eq!(read, vec!["c.txt".to_string(), "d.txt".to_string()]);
}

#[test]
fn plans_download_changes() {
    let local_files = vec![local("keep.txt", 2), local("local-only.txt", 1)];
    let remote_files = vec![
        remote("keep.txt", 2, Some("h")),
        remote("new/deep.txt", 8, Some("n")),
    ];
    let known = digests(&[("keep.txt", "h")]);
    let plan = plan(Direction::Download, &local_files, &remote_files, |path| {
        Ok(known[path].clone())
    })
    .unwrap();
    assert_eq!(
        plan.transfers,
        vec![Transfer {
            path: "new/deep.txt".into(),
            size: 8,
            reason: Reason::Missing,
        }]
    );
    assert_eq!(plan.same, 1);
    assert_eq!(plan.extra, vec!["local-only.txt".to_string()]);
}

#[test]
fn passes_digest_failure() {
    let result = plan(
        Direction::Upload,
        &[local("a", 1)],
        &[remote("a", 1, Some("h"))],
        |_| Err(CliError::usage("unreadable")),
    );
    assert!(result.is_err());
}

#[test]
fn walks_nested_files() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("sub/deeper")).unwrap();
    std::fs::write(dir.path().join("top.txt"), b"1").unwrap();
    std::fs::write(dir.path().join("sub/deeper/low.txt"), b"22").unwrap();
    std::fs::write(dir.path().join("sub/data.csv.aruna-part"), b"333").unwrap();
    std::fs::write(dir.path().join("sub/.data.csv.a1B2c3.aruna-part"), b"x").unwrap();
    let files = walk_local(dir.path()).unwrap();
    assert_eq!(
        files,
        vec![
            local("sub/data.csv.aruna-part", 3),
            local("sub/deeper/low.txt", 2),
            local("top.txt", 1),
        ]
    );
    assert_eq!(walk_local(dir.path()).unwrap(), files);
    let listed = [remote("sub/data.csv.aruna-part", 3, Some("h"))];
    let result = plan(Direction::Download, &files, &listed, |path| {
        assert_eq!(path, "sub/data.csv.aruna-part");
        Ok("h".into())
    })
    .unwrap();
    assert!(result.transfers.is_empty());
    assert_eq!(result.same, 1);
}

#[test]
fn refuses_unsafe_keys() {
    for key in ["a/b.txt", "a b/c:d", "x"] {
        assert_eq!(
            is_safe_key(key),
            !cfg!(windows) || !key.contains(':'),
            "{key}"
        );
    }
    for key in [
        "../x",
        "a/../x",
        "/abs",
        "a//b",
        "./a",
        "..\\outside.txt",
        "C:\\x",
        "",
        "report.txt.",
        "report.txt ",
        "dir./a",
        "dir /a",
    ] {
        assert!(!is_safe_key(key), "{key}");
    }
    let dir = tempfile::tempdir().unwrap();
    assert!(local_path(dir.path(), "..\\outside.txt").is_err());
    let path = local_path(dir.path(), "sub/new/a.txt").unwrap();
    assert_eq!(path, dir.path().join("sub").join("new").join("a.txt"));
}

#[cfg(unix)]
#[test]
fn refuses_linked_folders() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(outside.path(), dir.path().join("link")).unwrap();
    let error = local_path(dir.path(), "link/a.txt").unwrap_err();
    assert!(error.to_string().contains("is a link"), "{error}");
    std::fs::create_dir(dir.path().join("real")).unwrap();
    assert!(local_path(dir.path(), "real/a.txt").is_ok());
}

#[test]
fn finds_case_clashes() {
    let clashes = case_clashes(["A.txt", "b/c", "a.txt", "B/C", "b/c", "d"]);
    assert_eq!(clashes, vec!["A.txt", "a.txt", "B/C", "b/c"]);
    assert!(case_clashes(["a", "b", "a"]).is_empty());
}

#[test]
fn finds_normalized_clashes() {
    let composed = "caf\u{e9}.txt";
    let decomposed = "cafe\u{301}.txt";
    let clashes = case_clashes([composed, decomposed, "CAF\u{c9}.TXT", "other"]);
    assert_eq!(clashes, vec!["CAF\u{c9}.TXT", decomposed, composed]);
}

#[test]
fn finds_sigma_clashes() {
    assert_eq!(
        case_clashes(["\u{3a3}.txt", "\u{3c2}.txt"]),
        vec!["\u{3a3}.txt", "\u{3c2}.txt"]
    );
    let remote = ["\u{3c3}.txt", "same.txt"];
    let local = ["\u{3c2}.txt", "same.txt"];
    let clashes = case_clashes(remote.into_iter().chain(local));
    assert_eq!(clashes, vec!["\u{3c2}.txt", "\u{3c3}.txt"]);
}

// APFS and HFS+ refuse names that are not valid UTF-8, so macOS cannot hold such a file.
#[cfg(not(target_os = "macos"))]
#[test]
fn refuses_invalid_names() {
    // A name that is not valid Unicode stops the walk instead of syncing under a lossy key.
    let dir = tempfile::tempdir().unwrap();
    #[cfg(unix)]
    let name = {
        use std::os::unix::ffi::OsStrExt;
        std::ffi::OsStr::from_bytes(b"bad\xff.txt").to_os_string()
    };
    #[cfg(windows)]
    let name = {
        use std::os::windows::ffi::OsStringExt;
        std::ffi::OsString::from_wide(&[0x62, 0xD800, 0x2E, 0x74])
    };
    std::fs::write(dir.path().join(&name), b"x").unwrap();
    let error = walk_local(dir.path()).unwrap_err();
    assert!(error.to_string().contains("not valid UTF-8"), "{error}");
}

#[test]
fn finds_device_names() {
    // Windows opens a device for these parts in any folder, with any extension, case or spacing.
    for key in [
        "CON",
        "prn",
        "Aux",
        "nul.txt",
        "NUL.tar.gz",
        "con .txt",
        "CON  ",
        "conin$",
        "CONOUT$.log",
        "COM1",
        "com9.txt",
        "Lpt5",
        "lpt1 .x",
        "COM\u{b9}",
        "LPT\u{b2}.txt",
        "com\u{b3}",
        "data/CON/a.txt",
        "a/b/aux",
        "data/lpt3.csv",
    ] {
        assert!(names_device(key), "{key}");
    }
    // Microsoft's naming page lists COM1 to COM9 and LPT1 to LPT9 only, so COM0 and LPT0 are valid.
    for key in [
        "COM10",
        "COM0",
        "LPT0",
        "COM",
        "CONSOLE",
        "CONIN",
        "NULL",
        "AUXILIARY",
        "a.CON",
        " CON",
        "COM\u{b4}",
        "LPT\u{2079}",
        "CON_1",
        "",
        ".",
        "data/console/a.txt",
        "con-1/x",
    ] {
        assert!(!names_device(key), "{key}");
    }
}

#[test]
fn refuses_device_keys() {
    // Windows refuses device keys with a clear reason; Unix keeps saving them as plain files.
    let dir = tempfile::tempdir().unwrap();
    for key in ["CON", "data/nul.txt/x", "data/Com1.log"] {
        assert_eq!(is_safe_key(key), !cfg!(windows), "{key}");
        let result = local_path(dir.path(), key);
        match cfg!(windows) {
            true => {
                let error = result.unwrap_err().to_string();
                assert!(error.contains("names a Windows device"), "{error}");
            }
            false => assert_eq!(result.unwrap(), dir.path().join(key)),
        }
    }
}
