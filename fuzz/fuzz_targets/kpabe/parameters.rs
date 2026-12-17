//! Fuzzes public parameter imports against the fingerprint that the input's header names.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_fuzz::kpabe::{GENERATION, fixture};
use aruna_kpabe::scheme::PublicParameters;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    // Taking the fingerprint from the header lets inputs reach the point and target checks.
    let expected = data
        .get(5..37)
        .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
        .unwrap_or(*fixture().parameters.fingerprint());
    let Ok(parameters) = PublicParameters::from_bytes(data, GENERATION, &expected) else {
        return;
    };
    assert_eq!(
        parameters.to_bytes(),
        data,
        "accepted parameters are not canonical"
    );
});
