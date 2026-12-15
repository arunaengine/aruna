//! Fuzzes whole COMPOUNDs through the engine, before and inside a session.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_nfs::fuzzing::compound;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    compound(data);
});
