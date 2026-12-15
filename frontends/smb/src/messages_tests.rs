//! Property tests of the request decoders: arbitrary and mutated requests, round trips with
//! the test request builders and the create context chain.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use proptest::collection::vec;
use proptest::prelude::*;
use proptest::sample::Index;

use super::*;
use crate::testing::{
    Mutation, TestClient, close_body, connect_body, create_body, default_contexts, directory_body,
    flush_body, lock_body, mutation, negotiate_request, query_body, read_body, seeded, set_body,
    setup_body, write_body,
};
use crate::wire::{Command, Header, utf16_bytes};

const FILE: FileId = FileId {
    persistent: 3,
    volatile: 4,
};

/// A request: a default header followed by `body`.
fn request(body: &[u8]) -> Vec<u8> {
    TestClient::message(&Header::default(), body)
}

fn word(message: &[u8], at: usize) -> usize {
    u32::from_le_bytes([
        message[at],
        message[at + 1],
        message[at + 2],
        message[at + 3],
    ]) as usize
}

/// What the decoder of `command` returns, as debug text so results compare.
fn decoded(command: Command, message: &[u8]) -> Result<String, WireError> {
    Ok(match command {
        Command::Negotiate => format!("{:?}", parse_negotiate(message)?),
        Command::SessionSetup => format!("{:?}", parse_setup(message)?),
        Command::TreeConnect => format!("{:?}", parse_tree(message)?),
        Command::Create => format!("{:?}", parse_create(message)?),
        Command::Close => format!("{:?}", parse_close(message)?),
        Command::Flush => format!("{:?}", parse_flush(message)?),
        Command::Read => format!("{:?}", parse_read(message)?),
        Command::Write => format!("{:?}", parse_write(message)?),
        Command::Lock => format!("{:?}", parse_lock(message)?),
        Command::Ioctl => format!("{:?}", parse_ioctl(message)?),
        Command::QueryDirectory => format!("{:?}", parse_directory(message)?),
        Command::QueryInfo => format!("{:?}", parse_query(message)?),
        Command::SetInfo => format!("{:?}", parse_set(message)?),
        _ => format!("{:?}", parse_empty(message)?),
    })
}

fn structure_size(command: Command) -> u16 {
    match command {
        Command::Negotiate => 36,
        Command::SessionSetup => 25,
        Command::TreeConnect => 9,
        Command::Create | Command::Ioctl => 57,
        Command::Close | Command::Flush => 24,
        Command::Read | Command::Write => 49,
        Command::Lock => 48,
        Command::QueryDirectory | Command::SetInfo => 33,
        Command::QueryInfo => 41,
        _ => 4,
    }
}

/// A CREATE request whose context chain follows the name, eight-byte aligned.
fn create_request(contexts: &[CreateContext]) -> Vec<u8> {
    let mut message = request(&create_body("dir\\file.txt", 0x0012_0089, 1, 0));
    crate::wire::pad_to(&mut message, 8);
    let chain = context_chain(contexts);
    let offset = (message.len() as u32).to_le_bytes();
    message[HEADER_SIZE + 48..HEADER_SIZE + 52].copy_from_slice(&offset);
    message[HEADER_SIZE + 52..HEADER_SIZE + 56]
        .copy_from_slice(&(chain.len() as u32).to_le_bytes());
    message.extend_from_slice(&chain);
    message
}

fn ioctl_request(input: &[u8]) -> Vec<u8> {
    let mut body = vec![57, 0, 0, 0];
    body.extend_from_slice(&0x0014_0204u32.to_le_bytes());
    FILE.write(&mut body);
    body.extend_from_slice(&((HEADER_SIZE + 56) as u32).to_le_bytes());
    body.extend_from_slice(&(input.len() as u32).to_le_bytes());
    body.extend_from_slice(&[0u8; 12]);
    body.extend_from_slice(&65_536u32.to_le_bytes());
    body.extend_from_slice(&IOCTL_FSCTL.to_le_bytes());
    body.extend_from_slice(&[0u8; 4]);
    body.extend_from_slice(input);
    request(&body)
}

/// Valid requests for every decoder with the (offset, width) of their length, count and
/// offset fields.
fn templates() -> Vec<(Command, Vec<u8>, Vec<(usize, usize)>)> {
    let negotiate = request(&negotiate_request(&[0x0202, 0x0311], &default_contexts()));
    let first = word(&negotiate, HEADER_SIZE + 28);
    let create = create_request(&[
        CreateContext {
            name: b"MxAc".to_vec(),
            data: Vec::new(),
        },
        CreateContext {
            name: b"DH2Q".to_vec(),
            data: vec![7; 32],
        },
    ]);
    let chain = word(&create, HEADER_SIZE + 48);
    let mut create_fields = vec![(108, 2), (110, 2), (112, 4), (116, 4)];
    for at in [chain, chain + word(&create, chain)] {
        create_fields.extend([
            (at, 4),
            (at + 4, 2),
            (at + 6, 2),
            (at + 10, 2),
            (at + 12, 4),
        ]);
    }
    let locks = [(0, 10, LOCK_EXCLUSIVE), (20, 5, LOCK_SHARED)];
    let path = utf16_bytes("\\\\server\\data");
    vec![
        (
            Command::Negotiate,
            negotiate,
            vec![(66, 2), (92, 4), (96, 2), (first + 2, 2)],
        ),
        (
            Command::SessionSetup,
            request(&setup_body(b"NTLMSSP\0x")),
            vec![(76, 2), (78, 2)],
        ),
        (
            Command::TreeConnect,
            request(&connect_body(&path)),
            vec![(68, 2), (70, 2)],
        ),
        (Command::Create, create, create_fields),
        (Command::Close, request(&close_body(FILE, 1)), Vec::new()),
        (Command::Flush, request(&flush_body(FILE)), Vec::new()),
        (
            Command::Read,
            request(&read_body(FILE, 8, 4096)),
            vec![(68, 4), (72, 8), (96, 4)],
        ),
        (
            Command::Write,
            request(&write_body(FILE, 16, b"payload")),
            vec![(66, 2), (68, 4), (72, 8)],
        ),
        (
            Command::Lock,
            request(&lock_body(FILE, &locks)),
            vec![(66, 2), (88, 8), (96, 8), (112, 8)],
        ),
        (
            Command::Ioctl,
            ioctl_request(&[1; 24]),
            vec![(88, 4), (92, 4), (108, 4)],
        ),
        (
            Command::QueryDirectory,
            request(&directory_body(0x25, 0, FILE, "*.txt", 4096)),
            vec![(88, 2), (90, 2), (92, 4)],
        ),
        (
            Command::QueryInfo,
            request(&query_body(1, 4, 0, FILE, 1024)),
            vec![(68, 4), (72, 2), (76, 4)],
        ),
        (
            Command::SetInfo,
            request(&set_body(1, 4, FILE, &[0; 40])),
            vec![(68, 4), (72, 2)],
        ),
        (Command::Echo, request(&empty_body()), Vec::new()),
    ]
}

proptest! {
    #![proptest_config(seeded(256))]

    // Arbitrary bytes, alone or behind a header with the right StructureSize, decode to a
    // value or a WireError; reaching the end of the case means no decoder panicked.
    #[test]
    fn decoders_never_panic(
        code in 0u16..=0x12,
        tail in vec(any::<u8>(), 0..160),
        raw in vec(any::<u8>(), 0..80),
    ) {
        let command = Command::from_code(code).expect("a command code");
        let mut message = request(&structure_size(command).to_le_bytes());
        message.extend_from_slice(&tail);
        let _ = decoded(command, &message);
        let _ = decoded(command, &raw);
    }

    // A changed valid request decodes or fails; appended bytes change nothing, and a cut
    // request decodes the same value or fails.
    #[test]
    fn mutated_requests_bounded(choice in any::<Index>(), change in mutation()) {
        let templates = templates();
        let (command, message, fields) = &templates[choice.index(templates.len())];
        let original = decoded(*command, message);
        prop_assert!(original.is_ok(), "the {:?} template decodes", command);
        let result = decoded(*command, &change.apply(message, fields));
        match change {
            Mutation::Extend(_) => prop_assert_eq!(result, original),
            Mutation::Truncate(_) => prop_assert!(result.is_err() || result == original),
            Mutation::Flip(..) | Mutation::Field(..) => {}
        }
    }

    // A LOCK or NEGOTIATE count beyond the elements present is refused.
    #[test]
    fn counts_past_end(count in 3u16..=u16::MAX) {
        let shared = [(0, 1, LOCK_SHARED), (5, 1, LOCK_SHARED)];
        let mut lock = request(&lock_body(FILE, &shared));
        lock[66..68].copy_from_slice(&count.to_le_bytes());
        prop_assert_eq!(parse_lock(&lock).err(), Some(WireError::Truncated));
        let mut negotiate = request(&negotiate_request(&[0x0311, 0x0302], &[]));
        negotiate[66..68].copy_from_slice(&count.to_le_bytes());
        prop_assert_eq!(parse_negotiate(&negotiate).err(), Some(WireError::Truncated));
    }

    // The test request builders and the decoders agree on every field.
    #[test]
    fn requests_round_trip(
        file in (any::<u64>(), any::<u64>()),
        (offset, length) in (any::<u64>(), any::<u32>()),
        data in vec(any::<u8>(), 0..64),
        locks in vec((any::<u64>(), any::<u64>(), any::<u32>()), 1..4),
        name in "[a-zA-Z0-9 ._*-]{0,24}",
        numbers in (any::<u32>(), any::<u32>(), any::<u32>()),
    ) {
        let file = FileId { persistent: file.0, volatile: file.1 };
        let read = parse_read(&request(&read_body(file, offset, length))).expect("read decodes");
        prop_assert_eq!((read.length, read.offset, read.file_id), (length, offset, file));
        prop_assert_eq!((read.minimum, read.channel), (0, 0));
        let write = parse_write(&request(&write_body(file, offset, &data))).expect("write decodes");
        prop_assert_eq!((write.offset, write.file_id, &write.data), (offset, file, &data));
        let lock = parse_lock(&request(&lock_body(file, &locks))).expect("lock decodes");
        let expected: Vec<LockElement> = locks
            .iter()
            .map(|&(offset, length, flags)| LockElement { offset, length, flags })
            .collect();
        prop_assert_eq!((lock.file_id, lock.locks), (file, expected));
        let (desired, disposition, options) = numbers;
        let create = create_body(&name, desired, disposition, options);
        let create = parse_create(&request(&create)).expect("create decodes");
        prop_assert_eq!(&create.name, &utf16_bytes(&name));
        prop_assert_eq!((create.desired_access, create.disposition, create.options), numbers);
        prop_assert!(create.contexts.is_empty());
        let listing = directory_body(0x25, 2, file, &name, length);
        let listing = parse_directory(&request(&listing)).expect("directory decodes");
        prop_assert_eq!((&listing.pattern, listing.file_id), (&utf16_bytes(&name), file));
        prop_assert_eq!(listing.output_limit, length);
        let set = parse_set(&request(&set_body(1, 4, file, &data))).expect("set decodes");
        prop_assert_eq!((set.file_id, &set.buffer), (file, &data));
    }

    // Encoded create contexts decode to the same names and data.
    #[test]
    fn contexts_round_trip(
        contexts in vec((vec(any::<u8>(), 1..8), vec(any::<u8>(), 0..40)), 1..5),
    ) {
        let contexts: Vec<CreateContext> = contexts
            .into_iter()
            .map(|(name, data)| CreateContext { name, data })
            .collect();
        let parsed = parse_contexts(&context_chain(&contexts)).expect("the chain decodes");
        let pairs = |list: &[CreateContext]| -> Vec<(Vec<u8>, Vec<u8>)> {
            list.iter().map(|context| (context.name.clone(), context.data.clone())).collect()
        };
        prop_assert_eq!(pairs(&parsed), pairs(&contexts));
    }
}
