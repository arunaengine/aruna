//! Fuzzes the NTLM NEGOTIATE answer, AUTHENTICATE decoding and its verification.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_smb::fuzzing::ntlm;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    ntlm(data);
});
