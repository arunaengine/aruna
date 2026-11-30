//! Reads the engine version pinned in the coordinator build.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

fn main() -> Result<(), &'static str> {
    println!("cargo:rerun-if-changed=../../apps/coordinator/Cargo.lock");
    let lock = include_str!("../../apps/coordinator/Cargo.lock");
    let version = lock
        .split("[[package]]")
        .find_map(|package| {
            package
                .trim_start()
                .strip_prefix("name = \"uwe\"\nversion = \"")?
                .split('"')
                .next()
        })
        .ok_or("the coordinator lockfile must pin uwe")?;
    println!("cargo:rustc-env=UWE_VERSION={version}");
    Ok(())
}
