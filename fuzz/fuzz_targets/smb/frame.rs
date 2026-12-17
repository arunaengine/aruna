//! Fuzzes direct TCP framing and compound splitting of SMB messages and their elements.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_smb::fuzzing::frame;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    frame(data);
});
