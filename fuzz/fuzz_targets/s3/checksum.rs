//! Fuzzes S3 checksum header parsing and the validation of computed checksums.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_api_s3::fuzzing::checksum;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    checksum(data);
});
