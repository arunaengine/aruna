//! Tests the placeholder run store, task state counts and how outputs and directories are collected.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_workflow_contract::MAX_UPLOAD_BYTES;

use super::*;

#[test]
fn writes_placeholder_store() {
    let names = ["TOKEN".to_owned(), "API_KEY2".to_owned()];
    let placeholders = secret_placeholders(&names).expect("placeholders");
    assert!(placeholders[0].placeholder.starts_with("__ARUNA_SECRET_"));
    assert!(placeholders[1].placeholder.ends_with("_API_KEY2__"));
    let folder = tempfile::tempdir().expect("a folder");
    let path = folder.path().join("store.json");
    std::fs::write(&path, "old").expect("writes");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).expect("mode");
    write_placeholders(&path, &placeholders).expect("writes");
    let mode = std::fs::metadata(&path)
        .expect("exists")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);
    let rows: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).expect("reads")).expect("JSON");
    assert_eq!(rows[0]["name"], "TOKEN");
    assert_eq!(rows[0]["value"], placeholders[0].placeholder.as_str());
    for bad in ["", "1A", "A-B", "A B"] {
        assert!(secret_placeholders(&[bad.to_owned()]).is_err(), "{bad:?}");
    }
}

#[test]
fn counts_task_states() {
    let states = [
        TaskState::Requested,
        TaskState::Started,
        TaskState::Finished,
        TaskState::Reused,
        TaskState::Failed,
        TaskState::Stopped,
    ];
    let counts = progress(states.iter());
    let expected = ProgressCounts {
        requested: 6,
        running: 1,
        finished: 2,
        cached: 1,
        failed: 1,
        stopped: 1,
    };
    assert_eq!(counts, expected);
}

#[test]
fn collects_secondary_files() {
    let dir = tempfile::tempdir().unwrap();
    let out_dir = dir.path().join("outputs");
    std::fs::create_dir_all(&out_dir).unwrap();
    let bam = out_dir.join("sample 1.bam");
    let bai = out_dir.join("sample 1.bam.bai");
    std::fs::write(&bam, b"bam").unwrap();
    std::fs::write(&bai, b"bai").unwrap();
    let root = dir.path();
    let canon = std::fs::canonicalize(root).unwrap();
    let encoded_bam = format!("file://{}/sample%201.bam", out_dir.display());
    let encoded_bai = format!("file://{}/sample%201.bam.bai", out_dir.display());
    let mut outputs = json!({
        "aligned": {
            "class": "File",
            "location": encoded_bam,
            "secondaryFiles": [{
                "class": "File",
                "location": encoded_bai,
            }],
        }
    });
    let mut found = Vec::new();
    let mut missing_dirs = Vec::new();
    collect_output_paths(&outputs, root, &canon, None, &mut found, &mut missing_dirs);
    assert!(missing_dirs.is_empty());
    let sources: Vec<&str> = found.iter().map(|item| item.source.as_str()).collect();
    assert_eq!(
        sources,
        vec![
            bam.to_string_lossy().as_ref(),
            bai.to_string_lossy().as_ref()
        ]
    );
    let mut receipts = Receipts::default();
    receipts.insert(
        ReceiptKey {
            scope: None,
            basename: None,
            path: bam.to_string_lossy().into_owned(),
        },
        "aruna://results/run/sample 1.bam?version=v1".to_owned(),
    );
    receipts.insert(
        ReceiptKey {
            scope: None,
            basename: None,
            path: bai.to_string_lossy().into_owned(),
        },
        "aruna://results/run/sample 1.bam.bai?version=v2".to_owned(),
    );
    rewrite_locations(&mut outputs, &receipts, None);
    assert_eq!(
        outputs["aligned"]["location"],
        "aruna://results/run/sample 1.bam?version=v1"
    );
    assert_eq!(
        outputs["aligned"]["secondaryFiles"][0]["location"],
        "aruna://results/run/sample 1.bam.bai?version=v2"
    );
}

#[test]
fn derives_directory_prefixes() {
    let loc = "aruna://results/prefix/out_dir/a.txt?version=01J1";
    assert_eq!(
        output_prefix(loc, "out_dir/a.txt", "out_dir").as_deref(),
        Some("aruna://results/prefix/out_dir/")
    );
    assert_eq!(
        output_prefix(loc, "out_dir/a.txt", "empty_dir").as_deref(),
        Some("aruna://results/prefix/empty_dir/")
    );
    assert_eq!(
        output_prefix(
            "aruna://results/prefix/absent/empty_sub/?version=01J2",
            "absent/empty_sub",
            "absent",
        )
        .as_deref(),
        Some("aruna://results/prefix/absent/")
    );
    let mut value = json!({
        "bundle": {
            "class": "Directory",
            "location": "file:///work/outputs/out_dir",
            "listing": [
                {"class": "File", "location": "file:///work/outputs/out_dir/a.txt"},
                {"class": "File", "location": "file:///work/outputs/out_dir/b.txt"},
            ]
        },
        "empty": {
            "class": "Directory",
            "location": "file:///work/outputs/empty_dir",
            "listing": []
        }
    });
    let mut receipts = Receipts::default();
    for (path, uri) in [
        (
            "/work/outputs/out_dir/a.txt",
            "aruna://results/prefix/out_dir/a.txt?version=v1",
        ),
        (
            "/work/outputs/out_dir/b.txt",
            "aruna://results/prefix/out_dir/b.txt?version=v2",
        ),
        ("/work/outputs/out_dir", "aruna://results/prefix/out_dir/"),
        (
            "/work/outputs/empty_dir",
            "aruna://results/prefix/empty_dir/",
        ),
    ] {
        receipts.insert(
            ReceiptKey {
                scope: None,
                basename: None,
                path: path.to_owned(),
            },
            uri.to_owned(),
        );
    }
    rewrite_locations(&mut value, &receipts, None);
    assert_eq!(
        value["bundle"]["location"],
        "aruna://results/prefix/out_dir/"
    );
    assert_eq!(
        value["bundle"]["listing"][0]["location"],
        "aruna://results/prefix/out_dir/a.txt?version=v1"
    );
    assert_eq!(
        value["bundle"]["listing"][1]["location"],
        "aruna://results/prefix/out_dir/b.txt?version=v2"
    );
    assert_eq!(
        value["empty"]["location"],
        "aruna://results/prefix/empty_dir/"
    );
}

#[test]
fn collects_path_outputs() {
    let dir = tempfile::tempdir().unwrap();
    let out_dir = dir.path().join("outputs");
    std::fs::create_dir_all(&out_dir).unwrap();
    let main = out_dir.join("a.bam");
    let idx = out_dir.join("a.bam.bai");
    let extra = out_dir.join("extra.txt");
    std::fs::write(&main, b"bam").unwrap();
    std::fs::write(&idx, b"bai").unwrap();
    std::fs::write(&extra, b"extra").unwrap();
    let root = dir.path();
    let canon = std::fs::canonicalize(root).unwrap();
    let absent_path = out_dir.join("absent");
    let nested_path = out_dir.join("nested_absent");
    let remote_only = out_dir.join("remote_only");
    let outputs = json!({
        "aligned": {
            "class": "File",
            "location": format!("file://{}", main.display()),
            "secondaryFiles": [{
                "class": "File",
                "path": idx.to_string_lossy(),
            }],
        },
        "virtual_dir": {
            "class": "Directory",
            "location": "_:vdir",
            "listing": [{
                "class": "File",
                "path": extra.to_string_lossy(),
            }],
        },
        "missing_parent": {
            "class": "Directory",
            "location": format!("file://{}", absent_path.display()),
            "listing": [
                {
                    "class": "File",
                    "path": extra.to_string_lossy(),
                },
                {
                    "class": "Directory",
                    "location": format!("file://{}", nested_path.display()),
                    "listing": [{
                        "class": "File",
                        "path": extra.to_string_lossy(),
                        "basename": "renamed.txt",
                    }],
                },
            ],
        },
        "remote_parent": {
            "class": "Directory",
            "location": format!("file://{}", remote_only.display()),
            "listing": [{
                "class": "File",
                "location": "aruna://other/ext.txt?version=v9",
            }],
        },
    });
    let plan = plan_outputs(root, &canon, &[], Some(&outputs)).unwrap();
    let targets: Vec<&str> = plan.files.keys().map(String::as_str).collect();
    assert_eq!(
        targets,
        vec![
            "a.bam",
            "a.bam.bai",
            "absent/extra.txt",
            "absent/nested_absent/renamed.txt",
            "extra.txt",
        ]
    );
    assert_eq!(plan.missing_dirs.len(), 3);
    let mut receipts = Receipts::default();
    let mut dir_sample = HashMap::new();
    for (i, item) in plan.files.into_values().enumerate() {
        let loc = format!("aruna://results/run/{}?version=v{i}", item.target_path);
        record_sample(
            &mut dir_sample,
            item.parent_dir.as_deref(),
            &item.target_path,
            &loc,
        );
        for key in item.raw_targets {
            receipts.insert(key, loc.clone());
        }
        for key in item.fallback_targets {
            receipts.insert_fallback(key, loc.clone());
        }
    }
    finish_missing(plan.missing_dirs, &dir_sample, None, &mut receipts);
    let mut rewritten = outputs;
    rewrite_locations(&mut rewritten, &receipts, None);
    assert_eq!(
        rewritten["virtual_dir"]["listing"][0]["path"],
        "aruna://results/run/extra.txt?version=v4"
    );
    assert_eq!(
        rewritten["missing_parent"]["location"],
        "aruna://results/run/absent/"
    );
    assert_eq!(
        rewritten["missing_parent"]["listing"][0]["path"],
        "aruna://results/run/absent/extra.txt?version=v2"
    );
    assert_eq!(
        rewritten["missing_parent"]["listing"][1]["location"],
        "aruna://results/run/absent/nested_absent/"
    );
    assert_eq!(
        rewritten["missing_parent"]["listing"][1]["listing"][0]["path"],
        "aruna://results/run/absent/nested_absent/renamed.txt?version=v3"
    );
    // A missing directory with no delivered local children keeps no fabricated destination URI.
    assert_eq!(
        rewritten["remote_parent"]["location"],
        format!("file://{}", remote_only.display())
    );
}

#[test]
fn rewrites_nested_dirs() {
    let dir = tempfile::tempdir().unwrap();
    let out_dir = dir.path().join("outputs");
    let bundle = out_dir.join("bundle");
    let nested = bundle.join("nested");
    let empty = bundle.join("empty_sub");
    let only_empty = out_dir.join("only_empty");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::create_dir_all(&empty).unwrap();
    std::fs::create_dir_all(&only_empty).unwrap();
    let leaf = nested.join("leaf.txt");
    std::fs::write(&leaf, b"hi").unwrap();
    let canon_root = std::fs::canonicalize(dir.path()).unwrap();
    let mut files = Vec::new();
    let mut sub_dirs = Vec::new();
    walk_output(&bundle, "bundle", &canon_root, &mut files, &mut sub_dirs).unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(sub_dirs.len(), 2);
    let rels: Vec<&str> = sub_dirs.iter().map(|(_, _, rel)| rel.as_str()).collect();
    assert!(rels.contains(&"bundle/nested"), "{rels:?}");
    assert!(rels.contains(&"bundle/empty_sub"), "{rels:?}");
    assert_eq!(
        prefix_for("aruna://results/run", "only_empty"),
        "aruna://results/run/only_empty/"
    );
    assert_eq!(
        prefix_for("aruna://results/run/", "bundle/nested"),
        "aruna://results/run/bundle/nested/"
    );
}

// The task that made a file decides which of several outputs of equal content it is. Without one
// that made such a file, only a single output with that content counts, and none for an empty file.
#[test]
fn picks_known_output() {
    let dir = tempfile::tempdir().unwrap();
    let fetched = FetchedFiles::default();
    let file = dir.path().join("file");
    for (text, makers) in [("both", &["a", "b"][..]), ("one", &["a"]), ("", &["a"])] {
        std::fs::write(&file, text).unwrap();
        let made = makers
            .iter()
            .map(|maker| (maker.to_string(), format!("at {maker}")));
        let key = file_digest(&file).unwrap();
        fetched.lock().unwrap().insert(key, made.collect());
    }
    for (text, maker, known) in [
        ("both", Some("a"), Some("at a")),
        ("both", Some("b"), Some("at b")),
        ("both", None, None),
        ("one", None, Some("at a")),
        ("one", Some("b"), Some("at a")),
        ("", Some("a"), Some("at a")),
        ("", None, None),
        ("new", None, None),
    ] {
        std::fs::write(&file, text).unwrap();
        let found = match_fetched(&file, maker.map(str::to_owned), &fetched, MAX_UPLOAD_BYTES);
        assert_eq!(found.as_deref(), known, "{text:?} of {maker:?}");
    }
}

// No upload carries such a file, and a delivered one needs none, so any output with its content is
// better than none.
#[test]
fn finds_large_outputs() {
    let made = ["b", "a"].map(|maker| (maker.to_owned(), format!("at {maker}")));
    let made = HashMap::from(made);
    let limit = MAX_UPLOAD_BYTES as u64;
    for (size, upload, known) in [
        (limit, limit, None),
        (limit + 1, limit, Some("at a")),
        (1, 0, Some("at a")),
        (0, 0, None),
    ] {
        let found = pick_known(&made, None, size, upload);
        assert_eq!(found.map(String::as_str), known, "{size}, {upload}");
    }
}

#[test]
fn rejects_escaped_child() {
    let dir = tempfile::tempdir().unwrap();
    let out_dir = dir.path().join("outputs");
    std::fs::create_dir_all(&out_dir).unwrap();
    std::fs::write(dir.path().join("secrets.json"), b"secret").unwrap();
    let root = dir.path();
    let canon = std::fs::canonicalize(root).unwrap();
    let escaped = format!("{}/../secrets.json", out_dir.display());
    let outputs = json!({
        "missing_parent": {
            "class": "Directory",
            "location": format!("file://{}", out_dir.join("absent").display()),
            "listing": [{
                "class": "File",
                "path": escaped,
                "basename": "leak.json",
            }],
        }
    });
    let err = plan_outputs(root, &canon, &[], Some(&outputs))
        .err()
        .expect("escaped source must fail");
    assert!(matches!(err, ContractError::Invalid { .. }), "{err:?}");
}

#[test]
fn separates_reused_dirs() {
    let dir = tempfile::tempdir().unwrap();
    let out_dir = dir.path().join("outputs");
    let shared = out_dir.join("shared");
    let nested = shared.join("nested");
    std::fs::create_dir_all(&nested).unwrap();
    let f_path = shared.join("f.txt");
    let g_path = nested.join("g.txt");
    std::fs::write(&f_path, b"f").unwrap();
    std::fs::write(&g_path, b"g").unwrap();
    let root = dir.path();
    let canon = std::fs::canonicalize(root).unwrap();
    let absent = out_dir.join("absent");
    let listing = |name: &str| {
        json!({
            "class": "Directory",
            "location": format!("file://{}", shared.display()),
            "basename": name,
            "listing": [
                {
                    "class": "File",
                    "location": format!("file://{}", f_path.display()),
                    "secondaryFiles": [
                        {"class": "File", "location": format!("file://{}", g_path.display())},
                    ],
                },
                {
                    "class": "Directory",
                    "location": format!("file://{}", nested.display()),
                    "listing": [
                        {"class": "File", "location": format!("file://{}", g_path.display())},
                    ],
                },
            ],
        })
    };
    let outputs = json!({
        "bundle": {
            "class": "Directory",
            "location": format!("file://{}", shared.display()),
            "listing": [
                {
                    "class": "File",
                    "location": format!("file://{}", f_path.display()),
                    "secondaryFiles": [
                        {"class": "File", "location": format!("file://{}", g_path.display())},
                    ],
                },
                {
                    "class": "Directory",
                    "basename": "nested",
                    "listing": [
                        {"class": "File", "location": format!("file://{}", g_path.display())},
                    ],
                },
            ],
        },
        "missing_parent": {
            "class": "Directory",
            "location": format!("file://{}", absent.display()),
            "listing": [listing("left"), listing("right")],
        }
    });
    let plan = plan_outputs(root, &canon, &[], Some(&outputs)).unwrap();
    let targets: Vec<&str> = plan.files.keys().map(String::as_str).collect();
    assert_eq!(
        targets,
        vec![
            "absent/left/f.txt",
            "absent/left/nested/g.txt",
            "absent/right/f.txt",
            "absent/right/nested/g.txt",
            "shared/f.txt",
            "shared/nested/g.txt",
        ]
    );
    let mut receipts = Receipts::default();
    let mut dir_sample = HashMap::new();
    for (i, item) in plan.files.into_values().enumerate() {
        let loc = format!("aruna://results/run/{}?version=v{i}", item.target_path);
        record_sample(
            &mut dir_sample,
            item.parent_dir.as_deref(),
            &item.target_path,
            &loc,
        );
        for key in item.raw_targets {
            receipts.insert(key, loc.clone());
        }
        for key in item.fallback_targets {
            receipts.insert_fallback(key, loc.clone());
        }
    }
    for d in plan.dirs {
        let (rel, loc) = dir_sample.get(&d.target_path).expect("sample");
        let prefix = output_prefix(loc, rel, &d.target_path).expect("prefix");
        register_dir(d, prefix, &mut receipts);
    }
    finish_missing(plan.missing_dirs, &dir_sample, None, &mut receipts);
    let mut rewritten = outputs;
    rewrite_locations(&mut rewritten, &receipts, None);
    assert_eq!(
        rewritten["bundle"]["location"],
        "aruna://results/run/shared/"
    );
    assert_eq!(
        rewritten["bundle"]["listing"][0]["location"],
        "aruna://results/run/shared/f.txt?version=v4"
    );
    assert_eq!(
        rewritten["bundle"]["listing"][0]["secondaryFiles"][0]["location"],
        "aruna://results/run/shared/nested/g.txt?version=v5"
    );
    assert_eq!(
        rewritten["bundle"]["listing"][1]["listing"][0]["location"],
        "aruna://results/run/shared/nested/g.txt?version=v5"
    );
    assert_eq!(
        rewritten["missing_parent"]["location"],
        "aruna://results/run/absent/"
    );
    let left = &rewritten["missing_parent"]["listing"][0];
    let right = &rewritten["missing_parent"]["listing"][1];
    assert_eq!(left["location"], "aruna://results/run/absent/left/");
    assert_eq!(
        left["listing"][0]["location"],
        "aruna://results/run/absent/left/f.txt?version=v0"
    );
    assert_eq!(
        left["listing"][0]["secondaryFiles"][0]["location"],
        "aruna://results/run/absent/left/nested/g.txt?version=v1"
    );
    assert_eq!(
        left["listing"][1]["location"],
        "aruna://results/run/absent/left/nested/"
    );
    assert_eq!(
        left["listing"][1]["listing"][0]["location"],
        "aruna://results/run/absent/left/nested/g.txt?version=v1"
    );
    assert_eq!(right["location"], "aruna://results/run/absent/right/");
    assert_eq!(
        right["listing"][0]["location"],
        "aruna://results/run/absent/right/f.txt?version=v2"
    );
    assert_eq!(
        right["listing"][0]["secondaryFiles"][0]["location"],
        "aruna://results/run/absent/right/nested/g.txt?version=v3"
    );
    assert_eq!(
        right["listing"][1]["location"],
        "aruna://results/run/absent/right/nested/"
    );
    assert_eq!(
        right["listing"][1]["listing"][0]["location"],
        "aruna://results/run/absent/right/nested/g.txt?version=v3"
    );
}

#[test]
fn separates_symlink_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let out_dir = dir.path().join("outputs");
    let target = out_dir.join("shared.dat");
    let bundle = out_dir.join("bundle");
    let dir_a = bundle.join("a");
    let dir_b = bundle.join("b");
    std::fs::create_dir_all(&dir_a).unwrap();
    std::fs::create_dir_all(&dir_b).unwrap();
    std::fs::write(&target, b"payload").unwrap();
    let link_a = dir_a.join("data");
    let link_b = dir_b.join("data");
    std::os::unix::fs::symlink(&target, &link_a).unwrap();
    std::os::unix::fs::symlink(&target, &link_b).unwrap();
    let root = dir.path();
    let canon = std::fs::canonicalize(root).unwrap();
    let outputs = json!({
        "bundle": {
            "class": "Directory",
            "location": format!("file://{}", bundle.display()),
            "listing": [
                {
                    "class": "Directory",
                    "location": format!("file://{}", dir_a.display()),
                    "listing": [{"class": "File", "location": format!("file://{}", link_a.display())}],
                },
                {
                    "class": "Directory",
                    "location": format!("file://{}", dir_b.display()),
                    "listing": [{"class": "File", "location": format!("file://{}", link_b.display())}],
                },
            ],
        }
    });
    let plan = plan_outputs(root, &canon, &[], Some(&outputs)).unwrap();
    let targets: Vec<&str> = plan.files.keys().map(String::as_str).collect();
    assert_eq!(targets, vec!["bundle/a/data", "bundle/b/data"]);
    let mut receipts = Receipts::default();
    let mut dir_sample = HashMap::new();
    for (i, item) in plan.files.into_values().enumerate() {
        let loc = format!("aruna://results/run/{}?version=v{i}", item.target_path);
        record_sample(
            &mut dir_sample,
            item.parent_dir.as_deref(),
            &item.target_path,
            &loc,
        );
        for key in item.raw_targets {
            receipts.insert(key, loc.clone());
        }
        for key in item.fallback_targets {
            receipts.insert_fallback(key, loc.clone());
        }
    }
    for d in plan.dirs {
        let (rel, loc) = dir_sample.get(&d.target_path).expect("sample");
        let prefix = output_prefix(loc, rel, &d.target_path).expect("prefix");
        register_dir(d, prefix, &mut receipts);
    }
    let mut rewritten = outputs;
    rewrite_locations(&mut rewritten, &receipts, None);
    assert_eq!(
        rewritten["bundle"]["listing"][0]["listing"][0]["location"],
        "aruna://results/run/bundle/a/data?version=v0"
    );
    assert_eq!(
        rewritten["bundle"]["listing"][1]["listing"][0]["location"],
        "aruna://results/run/bundle/b/data?version=v1"
    );

    // Symlinked top-level dirs (`outputs/a` and `outputs/z -> a`) keep separate scopes, and
    // symlinked subdirs under a symlinked bundle (`outputs/tree_link -> workflow/tree`) keep
    // exact logical receipts for both `workflow/tree/{a,b}` and `outputs/tree_link/{a,b}`.
    let wf_tree = dir.path().join("workflow").join("tree");
    let shared_sub = dir.path().join("workflow").join("shared_sub");
    std::fs::create_dir_all(&wf_tree).unwrap();
    std::fs::create_dir_all(&shared_sub).unwrap();
    std::fs::write(shared_sub.join("item.txt"), b"item").unwrap();
    let sub_a = wf_tree.join("a");
    let sub_b = wf_tree.join("b");
    std::os::unix::fs::symlink(&shared_sub, &sub_a).unwrap();
    std::os::unix::fs::symlink(&shared_sub, &sub_b).unwrap();
    let tree_link = out_dir.join("tree_link");
    std::os::unix::fs::symlink(&wf_tree, &tree_link).unwrap();

    let dir_orig = out_dir.join("orig");
    std::fs::create_dir_all(&dir_orig).unwrap();
    let orig_file = dir_orig.join("f.txt");
    std::fs::write(&orig_file, b"orig").unwrap();
    let dir_alias = out_dir.join("z_alias");
    std::os::unix::fs::symlink(&dir_orig, &dir_alias).unwrap();
    let other_alias = dir.path().join("workflow").join("other_alias");
    std::os::unix::fs::symlink(&dir_orig, &other_alias).unwrap();

    let dir_outputs = json!({
        "orig": {
            "class": "Directory",
            "location": format!("file://{}", dir_orig.display()),
            "listing": [{"class": "File", "location": format!("file://{}", orig_file.display())}],
        },
        "alias": {
            "class": "Directory",
            "location": format!("file://{}/", dir_alias.display()),
            "path": dir_orig.to_string_lossy(),
            "listing": [{"class": "File", "location": format!("file://{}", dir_alias.join("f.txt").display())}],
        },
        "linked_tree": {
            "class": "Directory",
            "location": format!("file://{}", tree_link.display()),
            "listing": [
                {
                    "class": "Directory",
                    "location": format!("file://{}", shared_sub.display()),
                    "path": sub_a.to_string_lossy(),
                    "listing": [{
                        "class": "File",
                        "location": format!("file://{}", shared_sub.join("item.txt").display()),
                        "path": sub_a.join("item.txt").to_string_lossy(),
                    }],
                },
                {
                    "class": "Directory",
                    "location": format!("file://{}", sub_b.display()),
                    "listing": [{"class": "File", "location": format!("file://{}", sub_b.join("item.txt").display())}],
                },
            ],
        },
    });
    let plan2 = plan_outputs(root, &canon, &[], Some(&dir_outputs)).unwrap();
    let mut receipts2 = Receipts::default();
    let mut samples2 = HashMap::new();
    for (i, item) in plan2.files.into_values().enumerate() {
        let loc = format!("aruna://results/run/{}?version=v{i}", item.target_path);
        record_sample(
            &mut samples2,
            item.parent_dir.as_deref(),
            &item.target_path,
            &loc,
        );
        for key in item.raw_targets {
            receipts2.insert(key, loc.clone());
        }
        for key in item.fallback_targets {
            receipts2.insert_fallback(key, loc.clone());
        }
    }
    for d in plan2.dirs {
        let (rel, loc) = samples2.get(&d.target_path).expect("sample");
        let prefix = output_prefix(loc, rel, &d.target_path).expect("prefix");
        register_dir(d, prefix, &mut receipts2);
    }
    assert_eq!(
        receipts2.get(None, None, &format!("file://{}", other_alias.display())),
        None
    );
    assert_eq!(
        receipts2.child_scope(None, None, &other_alias.to_string_lossy()),
        None
    );
    let mut out2 = dir_outputs;
    rewrite_locations(&mut out2, &receipts2, None);
    assert_eq!(out2["orig"]["location"], "aruna://results/run/orig/");
    assert_eq!(
        out2["orig"]["listing"][0]["location"],
        "aruna://results/run/orig/f.txt?version=v0"
    );
    assert_eq!(out2["alias"]["location"], "aruna://results/run/z_alias/");
    assert_eq!(out2["alias"]["path"], "aruna://results/run/z_alias/");
    assert_eq!(
        out2["alias"]["listing"][0]["location"],
        "aruna://results/run/z_alias/f.txt?version=v3"
    );
    assert_eq!(
        out2["linked_tree"]["location"],
        "aruna://results/run/tree_link/"
    );
    assert_eq!(
        out2["linked_tree"]["listing"][0]["location"],
        "aruna://results/run/tree_link/a/"
    );
    assert_eq!(
        out2["linked_tree"]["listing"][0]["path"],
        "aruna://results/run/tree_link/a/"
    );
    assert_eq!(
        out2["linked_tree"]["listing"][0]["listing"][0]["location"],
        "aruna://results/run/tree_link/a/item.txt?version=v1"
    );
    assert_eq!(
        out2["linked_tree"]["listing"][0]["listing"][0]["path"],
        "aruna://results/run/tree_link/a/item.txt?version=v1"
    );
    assert_eq!(
        out2["linked_tree"]["listing"][1]["location"],
        "aruna://results/run/tree_link/b/"
    );
    assert_eq!(
        out2["linked_tree"]["listing"][1]["listing"][0]["location"],
        "aruna://results/run/tree_link/b/item.txt?version=v2"
    );
}

#[test]
fn filters_result_values() {
    let mixed = json!({
        "code": 1,
        "label": "ok",
        "text": "/work/outputs/a.txt",
        "texts": ["ok", "/work/outputs/b.txt"],
        "nums": [1, 2],
        "meta": {"ok": true},
        "file": {"class": "File", "location": "aruna://delivered/a.txt"},
        "dir": {"class": "Directory", "location": "aruna://delivered/d/"},
        "nested_rec": {"count": 3, "inner": {"class": "File", "location": "aruna://delivered/b.txt"}},
        "nested_arr": [{"nested": {"class": "Directory", "location": "aruna://delivered/c/"}}],
    });
    let delivered = ["/work/outputs/a.txt", "/work/outputs/b.txt"]
        .map(str::to_owned)
        .into();
    let kept = result_values(&mixed, &delivered).expect("values");
    assert_eq!(
        Value::Object(kept),
        json!({"code": 1, "label": "ok", "nums": [1, 2], "meta": {"ok": true}})
    );
    let only_files = json!({
        "a": {"class": "File", "location": "aruna://delivered/a.txt"},
        "b": [{"class": "Directory", "location": "aruna://delivered/b/"}],
    });
    assert!(result_values(&only_files, &delivered).is_none());
    assert!(result_values(&json!({}), &delivered).is_none());
}

/// How a delivery ends, and after how long, when the host answers it with `answers` in turn and then
/// always with the last one. The run is cancelled once `cancelled` ends.
async fn delivered(
    answers: &[HostRpcResult],
    cancelled: impl Future<Output = ()>,
) -> (Result<Option<String>, ContractError>, Duration) {
    use aruna_workflow_contract::CoordinatorToHost;
    use tokio::io::AsyncReadExt as _;

    let (near, mut far) = tokio::io::duplex(1 << 16);
    let (reader, writer) = tokio::io::split(near);
    let (rpc, _writer, _inbound) = crate::protocol::start(reader, writer);
    let host = async {
        let mut answers = answers.iter().peekable();
        loop {
            let mut prefix = [0; 4];
            far.read_exact(&mut prefix).await.expect("a frame");
            let length = aruna_workflow_contract::decode_frame_len(prefix).expect("a length");
            let mut frame = vec![0; length];
            far.read_exact(&mut frame).await.expect("a whole frame");
            let message = aruna_workflow_contract::decode_message(&frame).expect("a message");
            if let CoordinatorToHost::RpcRequest { call_id, .. } = message {
                let last = (*answers.peek().expect("an answer")).clone();
                if answers.len() > 1 {
                    answers.next();
                }
                rpc.answer(call_id, last);
            }
        }
    };
    let cancel = async {
        cancelled.await;
        rpc.cancel_token().cancel();
        std::future::pending().await
    };
    let call = HostRpcRequest::DeliverOutput {
        source_ref: "aruna://results/a.txt".into(),
        target_path: "a.txt".into(),
        create_only: false,
    };
    let start = Instant::now();
    tokio::select! {
        ended = deliver(&rpc, call, "a.txt") => (ended, start.elapsed()),
        () = host => unreachable!("the host never ends"),
        () = cancel => unreachable!("a cancel only ends the delivery"),
    }
}

// A node that is away for a while gets its result later. One that stays away leaves the run without
// a verdict after a quarter of an hour, and a refusal or a cancel ends the waiting at once.
#[tokio::test(start_paused = true)]
async fn waits_for_node() {
    use std::future::pending;

    let away = HostRpcResult::Failed(ContractError::internal("node b does not answer"));
    let location = "aruna://results/a.txt".to_owned();
    let stored = HostRpcResult::Delivered {
        location: location.clone(),
    };
    let secs = Duration::from_secs;

    let back = [away.clone(), away.clone(), away.clone(), stored];
    let (ended, took) = delivered(&back, pending()).await;
    assert_eq!((ended, took), (Ok(Some(location)), secs(1 + 2 + 4)));

    let (ended, took) = delivered(std::slice::from_ref(&away), pending()).await;
    let Err(ContractError::Internal { message }) = ended else {
        panic!("{ended:?}");
    };
    for part in ["The result a.txt", "Resume the run later", "node b"] {
        assert!(message.contains(part), "{message}");
    }
    assert_eq!(took, PATIENCE);

    let (ended, took) = delivered(&[away], tokio::time::sleep(secs(100))).await;
    assert_eq!((ended, took), (Ok(None), secs(100)));

    let denied = ContractError::Denied {
        message: "the quota is full".into(),
    };
    let refused = [HostRpcResult::Failed(denied.clone())];
    let (ended, took) = delivered(&refused, pending()).await;
    assert_eq!((ended, took), (Err(denied), Duration::ZERO));
}
