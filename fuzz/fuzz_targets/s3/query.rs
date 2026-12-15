//! Fuzzes the S3 query and header token guards against a count of the tokens.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_api_s3::fuzzing::query;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    query(data);
});
