//! Fuzzes SPNEGO client token decoding and the NegTokenResp round trip.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_smb::fuzzing::spnego;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    spnego(data);
});
