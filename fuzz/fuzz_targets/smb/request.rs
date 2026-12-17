//! Fuzzes every SMB2 request parser, chosen by the command in the input's header.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_smb::fuzzing::request;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    request(data);
});
