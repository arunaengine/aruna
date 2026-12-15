//! Fuzzes the argument decoder of every COMPOUND operation, named by the first byte.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_nfs::fuzzing::arguments;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    arguments(data);
});
