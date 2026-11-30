//! Reads the engine version pinned in the coordinator build.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

fn main() -> Result<(), &'static str> {
    println!("cargo:rerun-if-changed=../../apps/coordinator/Cargo.lock");
    let lock = include_str!("../../apps/coordinator/Cargo.lock");
    // `lines` also strips the `\r` of CRLF checkouts on Windows.
    let mut lines = lock.lines();
    let version = lines
        .by_ref()
        .find(|line| *line == "name = \"uwe\"")
        .and_then(|_| lines.next())
        .and_then(|line| line.strip_prefix("version = \"")?.strip_suffix('"'))
        .ok_or("the coordinator lockfile must pin uwe")?;
    println!("cargo:rustc-env=UWE_VERSION={version}");
    Ok(())
}
