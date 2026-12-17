//! Fuzzes RPC record marking; an accepted record re-frames and reads back unchanged.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_nfs::fuzzing::record;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    record(data);
});
