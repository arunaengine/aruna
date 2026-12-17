//! Fuzzes the transform header, decryption, and sealing and signing round trips.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_smb::fuzzing::transform;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    transform(data);
});
