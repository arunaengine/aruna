//! Fuzzes SMB2 header decoding; an accepted header re-encodes to the same bytes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_smb::fuzzing::header;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    header(data);
});
