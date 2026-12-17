//! Fuzzes ONC RPC call parsing; the canonical form of an accepted call parses the same.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_nfs::fuzzing::call;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    call(data);
});
