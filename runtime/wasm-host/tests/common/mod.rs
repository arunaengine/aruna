//! Checks the plugin tests that build examples share: the toolchains, the limits and the cache
//! of built examples.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::Command;

use aruna_plugin_contract::artifact::ArtifactDigest;
use aruna_wasm_host::limits::Limits;
use aruna_wasm_host::package::build_with;
use aruna_wasm_host::runtime::Runtime;

/// Build output inside a project or library folder, which no build reads.
const OUTPUT: [&str; 4] = [".aruna", "__pycache__", "node_modules", "target"];

/// Repository paths besides the example that decide what its build writes and how it is checked.
const SHARED: [&str; 9] = [
    "plugins/sdk",
    "plugins/wit",
    "runtime/wasm-host/src",
    "runtime/wasm-host/Cargo.toml",
    "domain/plugin-contract/src",
    "domain/plugin-contract/Cargo.toml",
    "Cargo.toml",
    "Cargo.lock",
    "rust-toolchain.toml",
];

/// Fails the test unless `program` runs and, for Rust, the wasm target is installed. The tests
/// that build examples are ignored by default, so only a run on purpose reaches this.
pub fn require(language: &str, program: &str) {
    let runs = Command::new(program)
        .arg("--version")
        .output()
        .is_ok_and(|out| out.status.success());
    assert!(runs, "{language}: `{program}` is not installed");
    if language == "rust" {
        assert!(
            wasm_target(),
            "rust: the wasm32-unknown-unknown target is not installed"
        );
    }
}

/// Whether the toolchain has the `wasm32-unknown-unknown` standard library.
fn wasm_target() -> bool {
    let libdir = Command::new("rustc")
        .args([
            "--print",
            "target-libdir",
            "--target",
            "wasm32-unknown-unknown",
        ])
        .output()
        .ok()
        .filter(|out| out.status.success())
        .map(|out| PathBuf::from(String::from_utf8_lossy(&out.stdout).trim()));
    libdir.is_some_and(|dir| dir.is_dir())
}

pub fn limits() -> Limits {
    Limits {
        memory: 512 << 20,
        fuel: 1 << 40,
        ..Limits::default()
    }
}

pub fn example_folder(name: &str) -> PathBuf {
    repository().join("plugins/examples").join(name)
}

/// The checkout the test runs in. nextest sets the variable at run time, so a test archive
/// extracted elsewhere reads its own checkout.
fn repository() -> PathBuf {
    let manifest = std::env::var_os("CARGO_MANIFEST_DIR")
        .map_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")), PathBuf::from);
    manifest.join("../..")
}

/// Builds example `name` on `runtime`, or reads the artifact of an earlier build of the same
/// inputs. Each test runs in its own process, so a lock per example lets one process build while
/// the others wait; it also keeps two builds out of one project folder.
pub fn build_example(name: &str, runtime: &Runtime) -> Vec<u8> {
    let cache = repository().join("target/plugin-example-cache");
    std::fs::create_dir_all(&cache).unwrap();
    let slot = cache.join(name.replace('/', "-"));
    let lock = File::create(slot.with_extension("lock")).unwrap();
    lock.lock().unwrap();
    let (artifact, key) = (slot.with_extension("wasm"), slot.with_extension("key"));
    let digest = input_digest(&example_folder(name));
    if std::fs::read_to_string(&key).is_ok_and(|stored| stored == digest) {
        return std::fs::read(&artifact).unwrap();
    }
    let built = build_with(&example_folder(name), runtime);
    let built = built.unwrap_or_else(|error| panic!("{name}: {error}"));
    // The key is cleared first and written last, so a stored key always names a whole artifact.
    std::fs::write(&key, "").unwrap();
    std::fs::write(&artifact, &built.artifact).unwrap();
    std::fs::write(&key, digest).unwrap();
    built.artifact
}

/// The digest of the example's files and of the shared files.
fn input_digest(project: &Path) -> String {
    let root = repository();
    let mut inputs = Vec::new();
    append(&mut inputs, &root, project);
    for path in SHARED {
        append(&mut inputs, &root, &root.join(path));
    }
    ArtifactDigest::of(&inputs).to_string()
}

/// Appends every file below `path` in name order with its length and its path below `root`, so
/// a moved checkout keeps its keys. Output is left out.
fn append(inputs: &mut Vec<u8>, root: &Path, path: &Path) {
    if path.is_file() {
        let bytes = std::fs::read(path).unwrap();
        let relative = path.strip_prefix(root).unwrap_or(path);
        inputs.extend_from_slice(relative.to_string_lossy().as_bytes());
        inputs.push(0);
        inputs.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        inputs.extend_from_slice(&bytes);
        return;
    }
    let mut entries: Vec<PathBuf> = (std::fs::read_dir(path).unwrap())
        .map(|entry| entry.unwrap().path())
        .collect();
    entries.sort();
    for entry in entries {
        let name = entry.file_name().unwrap_or_default().to_string_lossy();
        if !OUTPUT.contains(&&*name) && !name.ends_with(".wasm") {
            append(inputs, root, &entry);
        }
    }
}
