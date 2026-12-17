//! Fuzzes shard stream frames and ALPN names; accepted frames round trip.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![no_main]

use aruna_p2p::fuzzing::frame;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    frame(data);
});
