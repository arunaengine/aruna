//! Fuzzes plain user key imports and opens the fixed envelope with every accepted key.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_fuzz::kpabe::{CONTEXT, OBJECT, encode, fixture, import};
use aruna_kpabe::envelope::open;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let fixture = fixture();
    let Ok(key) = import(&fixture.parameters, data) else {
        return;
    };
    let encoded = encode(&key).expect("an accepted key re-encodes");
    assert_eq!(encoded, data, "an accepted key is not canonical");
    if let Ok(object) = open(&fixture.parameters, &key, &fixture.envelope, CONTEXT) {
        assert_eq!(
            object.as_bytes(),
            &OBJECT,
            "a key opened another object key"
        );
    }
});
