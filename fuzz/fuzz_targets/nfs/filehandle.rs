//! Fuzzes filehandle opening and the seal and open round trip under a fixed key.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_nfs::fuzzing::filehandle;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    filehandle(data);
});
