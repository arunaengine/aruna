//! Unit tests for SMB2 framing, headers, transform headers and compound splitting.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::testing::{mutation, seeded};
use futures_util::FutureExt;
use proptest::collection::vec;
use proptest::prelude::*;
use tokio::io::AsyncWriteExt;

const HEADER_PREFIX: &[u8] = b"\xFESMB\x40\x00";

fn element(command: u16, message_id: u64, body: &[u8]) -> Vec<u8> {
    let header = Header {
        command,
        message_id,
        credits: 1,
        ..Header::default()
    };
    let mut out = Vec::new();
    header.encode(&mut out);
    out.extend_from_slice(body);
    out
}

#[test]
fn header_round_trip() {
    let sync = Header {
        credit_charge: 2,
        status: 0xC000_0022,
        command: 5,
        credits: 31,
        flags: FLAG_RESPONSE | FLAG_RELATED,
        next_command: 0,
        message_id: 77,
        async_id: 0,
        tree_id: 9,
        session_id: 0x1122_3344_5566_7788,
        signature: [3u8; 16],
    };
    let mut bytes = Vec::new();
    sync.encode(&mut bytes);
    assert_eq!(bytes.len(), HEADER_SIZE);
    assert_eq!(Header::decode(&bytes), Ok(sync.clone()));
    let pending = Header {
        flags: FLAG_RESPONSE | FLAG_ASYNC,
        async_id: 0xAB,
        tree_id: 0,
        ..sync
    };
    let mut bytes = Vec::new();
    pending.encode(&mut bytes);
    assert_eq!(&bytes[32..40], &0xABu64.to_le_bytes());
    assert_eq!(Header::decode(&bytes), Ok(pending));
}

#[test]
fn header_rejects_garbage() {
    assert_eq!(Header::decode(&[0u8; 10]), Err(WireError::Truncated));
    let mut bytes = Vec::new();
    Header::default().encode(&mut bytes);
    bytes[0] = 0xFF;
    assert!(Header::decode(&bytes).is_err());
    let mut bytes = Vec::new();
    Header::default().encode(&mut bytes);
    bytes[4] = 63;
    assert!(Header::decode(&bytes).is_err());
}

#[test]
fn compound_round_trip() {
    let first = element(5, 1, &[1u8; 57]);
    let second = element(16, 2, &[2u8; 41]);
    let third = element(6, 3, &[3u8; 24]);
    let mut joined = join_compound(vec![first.clone(), second.clone(), third.clone()]);
    let parts = split_compound(&joined).expect("compound splits");
    assert_eq!(parts.len(), 3);
    let padded = first.len().next_multiple_of(8);
    assert_eq!(parts[0].len(), padded);
    assert_eq!(
        Header::decode(parts[0]).expect("header").next_command as usize,
        padded
    );
    assert_eq!(&parts[0][HEADER_SIZE..first.len()], &first[HEADER_SIZE..]);
    assert_eq!(parts[1].len(), second.len().next_multiple_of(8));
    assert_eq!(Header::decode(parts[1]).expect("header").message_id, 2);
    assert_eq!(Header::decode(parts[2]).expect("header").next_command, 0);
    assert_eq!(parts[2], &third[..]);
    joined[20..24].copy_from_slice(&13u32.to_le_bytes());
    assert!(split_compound(&joined).is_err(), "misaligned NextCommand");
    joined[20..24].copy_from_slice(&32u32.to_le_bytes());
    assert!(
        split_compound(&joined).is_err(),
        "NextCommand inside the header"
    );
    joined[20..24].copy_from_slice(&4096u32.to_le_bytes());
    assert!(split_compound(&joined).is_err(), "NextCommand past the end");
}

#[test]
fn buffers_stay_bounded() {
    let message = vec![0u8; 100];
    assert_eq!(buffer_at(&message, 64, 36).map(<[u8]>::len), Ok(36));
    assert!(buffer_at(&message, 64, 37).is_err());
    assert!(buffer_at(&message, 10, 4).is_err());
    assert!(buffer_at(&message, usize::MAX, 4).is_err());
    assert_eq!(buffer_at(&message, 0, 0), Ok(&[][..]));
}

#[test]
fn utf16_rejects_odd() {
    assert_eq!(utf16_text(&utf16_bytes("Grüße")), Some("Grüße".to_owned()));
    assert_eq!(utf16_text(&[0x41]), None);
    assert_eq!(utf16_text(&[0x00, 0xD8]), None);
}

#[test]
fn transform_associated_data() {
    let header = TransformHeader {
        signature: [9u8; 16],
        nonce: [7u8; 16],
        message_size: 300,
        flags: TransformHeader::ENCRYPTED,
        session_id: 42,
    };
    let mut bytes = Vec::new();
    header.encode(&mut bytes);
    assert_eq!(bytes.len(), TRANSFORM_SIZE);
    assert_eq!(TransformHeader::decode(&bytes), Ok(header.clone()));
    let associated = header.associated();
    assert_eq!(associated.len(), 32);
    assert_eq!(&associated[..16], &[7u8; 16]);
    assert_eq!(&associated[24..], &42u64.to_le_bytes());
}

#[tokio::test]
async fn limit_precedes_allocation() {
    let (mut client, mut server) = tokio::io::duplex(64);
    client
        .write_all(&[0, 0xFF, 0xFF, 0xFF])
        .await
        .expect("prefix written");
    assert_eq!(
        read_frame(&mut server, 1024).await,
        Err(WireError::TooLarge(0x00FF_FFFF))
    );
}

#[tokio::test]
async fn frame_round_trip() {
    let (mut client, mut server) = tokio::io::duplex(1024);
    let message = element(13, 4, &[4, 0, 0, 0]);
    write_frame(&mut client, &frame(&message).expect("frame"))
        .await
        .expect("written");
    assert_eq!(read_frame(&mut server, 1024).await, Ok(Some(message)));
    drop(client);
    assert_eq!(read_frame(&mut server, 1024).await, Ok(None));
}

#[tokio::test]
async fn frame_type_zero() {
    let (mut client, mut server) = tokio::io::duplex(64);
    client
        .write_all(&[0x85, 0, 0, 0])
        .await
        .expect("prefix written");
    assert!(read_frame(&mut server, 1024).await.is_err());
}

/// Random bytes, half of them starting with `prefix` so a decoder reaches its fields.
fn prefixed(prefix: &'static [u8], longest: usize) -> impl Strategy<Value = Vec<u8>> {
    (vec(any::<u8>(), 0..longest), any::<bool>()).prop_map(move |(mut bytes, framed)| {
        if framed && bytes.len() >= prefix.len() {
            bytes[..prefix.len()].copy_from_slice(prefix);
        }
        bytes
    })
}

/// A header as `decode` returns it: the id the other form uses is zero.
fn header_value() -> impl Strategy<Value = Header> {
    let small = (
        any::<u16>(),
        any::<u32>(),
        any::<u16>(),
        any::<u16>(),
        any::<u32>(),
    );
    let large = (
        any::<u32>(),
        any::<u64>(),
        any::<u64>(),
        any::<u32>(),
        any::<u64>(),
    );
    (small, large, any::<[u8; 16]>()).prop_map(|(small, large, signature)| {
        let (credit_charge, status, command, credits, flags) = small;
        let (next_command, message_id, async_id, tree_id, session_id) = large;
        let asynchronous = flags & FLAG_ASYNC != 0;
        Header {
            credit_charge,
            status,
            command,
            credits,
            flags,
            next_command,
            message_id,
            async_id: if asynchronous { async_id } else { 0 },
            tree_id: if asynchronous { 0 } else { tree_id },
            session_id,
            signature,
        }
    })
}

/// Sizes around zero and the top of the address space.
fn edge() -> impl Strategy<Value = usize> {
    prop_oneof![0usize..256, (usize::MAX - 256)..=usize::MAX, any::<usize>()]
}

proptest! {
    #![proptest_config(seeded(512))]

    // Any bytes decode to a header or a WireError. An accepted header re-encodes to the same
    // 64 bytes, except the sync Reserved field that decoding skips.
    #[test]
    fn header_decode_canonical(bytes in prefixed(HEADER_PREFIX, 96)) {
        if let Ok(header) = Header::decode(&bytes) {
            let mut encoded = Vec::new();
            header.encode(&mut encoded);
            let mut expected = bytes[..HEADER_SIZE].to_vec();
            if header.flags & FLAG_ASYNC == 0 {
                expected[32..36].fill(0);
            }
            prop_assert_eq!(encoded, expected);
        }
    }

    #[test]
    fn headers_round_trip(header in header_value()) {
        let mut bytes = Vec::new();
        header.encode(&mut bytes);
        prop_assert_eq!(Header::decode(&bytes), Ok(header));
    }

    // An accepted transform header re-encodes to the same 52 bytes except Reserved, so every
    // field value round trips.
    #[test]
    fn transform_decode_canonical(bytes in prefixed(&TRANSFORM_ID, 80)) {
        if let Ok(header) = TransformHeader::decode(&bytes) {
            let mut encoded = Vec::new();
            header.encode(&mut encoded);
            let mut expected = bytes[..TRANSFORM_SIZE].to_vec();
            expected[40..42].fill(0);
            prop_assert_eq!(&encoded, &expected);
            prop_assert_eq!(TransformHeader::decode(&encoded), Ok(header));
        }
    }

    // Splitting never panics. Accepted parts are headers that tile the input, and every part
    // but the last is eight-byte aligned and as long as its NextCommand.
    #[test]
    fn compound_split_tiles(
        bodies in vec(vec(any::<u8>(), 0..40), 1..4),
        change in mutation(),
        raw in prefixed(HEADER_PREFIX, 200),
    ) {
        let elements: Vec<Vec<u8>> = bodies
            .iter()
            .enumerate()
            .map(|(index, body)| element(5, index as u64, body))
            .collect();
        let joined = join_compound(elements.clone());
        let parts = split_compound(&joined).expect("a joined compound splits");
        prop_assert_eq!(parts.len(), elements.len());
        let mut fields = Vec::new();
        let mut start = 0;
        for (part, element) in parts.iter().zip(&elements) {
            prop_assert_eq!(&part[HEADER_SIZE..element.len()], &element[HEADER_SIZE..]);
            fields.push((start + 20, 4));
            start += part.len();
        }
        for input in [change.apply(&joined, &fields), raw] {
            let Ok(parts) = split_compound(&input) else {
                continue;
            };
            prop_assert_eq!(parts.concat(), input.as_slice());
            for (index, part) in parts.iter().enumerate() {
                let next = Header::decode(part).expect("each part has a header").next_command;
                let last = index + 1 == parts.len();
                prop_assert_eq!(next as usize, if last { 0 } else { part.len() });
                prop_assert!(last || part.len().is_multiple_of(8));
            }
        }
    }

    // A header-relative buffer is the exact slice inside the message or a WireError, for any
    // offset and length up to usize::MAX; every byte differs, so a shifted slice shows.
    #[test]
    fn buffer_bounds_hold(
        size in 0usize..200,
        offset in prop_oneof![60usize..200, edge()],
        length in prop_oneof![0usize..80, edge()],
    ) {
        let message: Vec<u8> = (0..size).map(|index| index as u8).collect();
        let inside = offset >= HEADER_SIZE
            && offset.checked_add(length).is_some_and(|end| end <= size);
        match buffer_at(&message, offset, length) {
            Ok(slice) if length == 0 => prop_assert!(slice.is_empty()),
            Ok(slice) => {
                prop_assert!(inside);
                prop_assert_eq!(slice, &message[offset..offset + length]);
            }
            Err(_) => prop_assert!(length > 0 && !inside),
        }
    }

    // Text round trips through UTF-16LE, and accepted bytes re-encode unchanged.
    #[test]
    fn utf16_round_trip(text in any::<String>(), bytes in vec(any::<u8>(), 0..64)) {
        prop_assert_eq!(utf16_text(&utf16_bytes(&text)), Some(text));
        if let Some(decoded) = utf16_text(&bytes) {
            prop_assert_eq!(utf16_bytes(&decoded), bytes);
        }
    }

    // Reading a frame from any bytes never panics, a declared length above the limit is
    // refused before the body is read, and a framed message reads back unchanged.
    #[test]
    fn frame_reader_bounded(
        bytes in prefixed(&[0], 64),
        limit in 0usize..32,
        message in vec(any::<u8>(), 4..48),
    ) {
        let mut input = &bytes[..];
        let result = read_frame(&mut input, limit).now_or_never().expect("a slice never pends");
        if let [0, high, middle, low, ..] = bytes[..] {
            let declared = u32::from_be_bytes([0, high, middle, low]) as usize;
            if declared > limit {
                prop_assert_eq!(result, Err(WireError::TooLarge(declared)));
            }
        }
        let framed = frame(&message).expect("the message fits a frame");
        let mut input = &framed[..];
        let read = read_frame(&mut input, 64).now_or_never().expect("a slice never pends");
        prop_assert_eq!(read, Ok(Some(message)));
    }
}
