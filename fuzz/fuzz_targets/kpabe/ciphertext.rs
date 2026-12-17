//! Fuzzes KEM ciphertext decoding and decapsulates every accepted one with the fixed kpabe key.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_fuzz::kpabe::{CONTEXT, fixture};
use aruna_kpabe::scheme::{Ciphertext, decapsulate};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let fixture = fixture();
    let Ok(ciphertext) = Ciphertext::from_bytes(&fixture.parameters, data) else {
        return;
    };
    let encoded = ciphertext
        .to_bytes()
        .expect("an accepted ciphertext re-encodes");
    assert_eq!(encoded, data, "an accepted ciphertext is not canonical");
    if let Ok(shared) = decapsulate(&fixture.parameters, &fixture.key, &ciphertext) {
        shared.derive(CONTEXT).expect("a recovered key derives");
    }
});
